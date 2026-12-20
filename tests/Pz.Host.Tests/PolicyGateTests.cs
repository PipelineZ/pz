using System.Security.Cryptography;
using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;
using Pz.Engine.Execution;
using Pz.Host.Policy;

namespace Pz.Host.Tests;

/// <summary>policy.yml and the plan gate through the host, on copies of the shipped sample project (localfiles
/// sources, three replace sinks): what each rule refuses, that a refusal reads nothing and touches no target, and
/// that the effects hash is stable and moves only with effects.</summary>
[Collection("console-serialized")]
public sealed class PolicyGateTests : IDisposable
{
    /// <summary>Changes one sink's strategy where the sample template declares it, under its entity in
    /// connections.yml: a change to what a run would write.</summary>
    private void SwitchOrderTotalsToAppend()
    {
        var connections = Path.Combine(_work, "connections.yml");
        var text = File.ReadAllText(connections);
        var edited = text.Replace(
            "    order_totals:\n      write:\n        strategy: replace\n",
            "    order_totals:\n      write:\n        strategy: append\n        duplicates: accept\n",
            StringComparison.Ordinal);
        Assert.NotEqual(text, edited);
        File.WriteAllText(connections, edited);
    }

    private readonly string _work = NewCopy();
    private readonly List<string> _extra = [];

    public void Dispose()
    {
        foreach (var dir in new[] { _work }.Concat(_extra))
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    private static string NewCopy()
    {
        var to = Path.Combine(Path.GetTempPath(), "pz-host-policy-tests", Guid.NewGuid().ToString("N"));
        var from = Path.Combine(AppContext.BaseDirectory, "TemplatesSample");
        Directory.CreateDirectory(to);
        foreach (var dir in Directory.GetDirectories(from, "*", SearchOption.AllDirectories))
        {
            Directory.CreateDirectory(Path.Combine(to, Path.GetRelativePath(from, dir)));
        }

        foreach (var file in Directory.GetFiles(from, "*", SearchOption.AllDirectories))
        {
            File.Copy(file, Path.Combine(to, Path.GetRelativePath(from, file)), overwrite: true);
        }

        return to;
    }

    private void Policy(string yaml, string? dir = null) =>
        File.WriteAllText(Path.Combine(dir ?? _work, "policy.yml"), "version: 1\n" + yaml);

    private static ProjectSession Open(
        PzHost host, string dir, string? env = null, PolicyActor? actor = null)
    {
        var opened = host.Open(dir, new OpenOptions(Environment: env, Actor: actor));
        Assert.True(opened.Ok, string.Join("; ", opened.Errors.Select(e => e.Message)));
        var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        return session;
    }

    private static Dictionary<string, string> Tree(string dir) =>
        Directory.Exists(dir)
            ? Directory.GetFiles(dir, "*", SearchOption.AllDirectories).ToDictionary(
                f => Path.GetRelativePath(dir, f).Replace('\\', '/'),
                f => Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(f))))
            : [];

    private sealed class Counts
    {
        public int SourceOpens;
        public int SinkOpens;
    }

    private static PzHost CountingHost(Counts counts) => new(new HostOptions
    {
        RegistryFactory = (_, _, _, _) =>
        {
            var registry = BuiltinConnectors.CreateRegistry();
            var swapped = new ConnectorRegistry();
            foreach (var (name, source) in registry.Sources)
            {
                swapped.AddSource(name, name == "localfiles" ? new CountingSource(source, counts) : source);
            }

            foreach (var (name, sink) in registry.Sinks)
            {
                swapped.AddSink(name, name == "localfiles" ? new CountingSink(sink, counts) : sink);
            }

            return Task.FromResult(new RegistryLease(swapped, null));
        },
    });

    private static async Task<HostResult<RunOutcome>> RunAsync(
        PzHost host, string dir, RunRequest request, string? env = null, PolicyActor? actor = null,
        TextWriter? events = null)
    {
        var session = Open(host, dir, env, actor);
        var observer = events is null ? null : new RunObserver(() => new JsonRenderer(events));
        return await session.RunAsync(request, observer, CancellationToken.None);
    }

    private static async Task<PlanReport> PlanAsync(string dir, string? env = null, PolicyActor? actor = null)
    {
        var session = Open(new PzHost(), dir, env, actor);
        var planned = await session.PlanAsync(new PlanOptions(All: true), CancellationToken.None);
        Assert.True(planned.Ok, string.Join("; ", planned.Errors.Select(e => e.Message)));
        return planned.Value!;
    }

    private const string AgentSandboxOnly = """
        environments:
          prod:
            agent:
              run: sandbox
              connections: { read: ["*"], write: [] }
        """;

    // ---- the effects hash ----

    [Fact]
    public async Task The_effects_hash_is_the_same_on_two_roots_and_carries_no_path()
    {
        var other = NewCopy();
        _extra.Add(other);
        var one = await PlanAsync(_work);
        var two = await PlanAsync(other);

        Assert.NotEmpty(one.Effects);
        Assert.Equal(one.EffectsHash, two.EffectsHash);
        Assert.StartsWith("sha256:", one.EffectsHash, StringComparison.Ordinal);
        var canonical = System.Text.Encoding.UTF8.GetString(EffectsHasher.Canonical(one.Effects));
        Assert.DoesNotContain(_work, canonical, StringComparison.Ordinal);
        Assert.DoesNotContain("\\", canonical, StringComparison.Ordinal);
        Assert.DoesNotContain("select", canonical, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task The_effects_hash_moves_with_the_sql_and_the_strategy_not_with_comments_in_unrelated_files()
    {
        var before = (await PlanAsync(_work)).EffectsHash;
        File.AppendAllText(Path.Combine(_work, "README.md"), "\nmore prose\n");
        Assert.Equal(before, (await PlanAsync(_work)).EffectsHash);

        SwitchOrderTotalsToAppend();
        Assert.NotEqual(before, (await PlanAsync(_work)).EffectsHash);
    }

    [Fact]
    public async Task A_plan_and_a_sandbox_report_over_the_same_project_hash_alike()
    {
        var plan = await PlanAsync(_work);
        var sandbox = (await RunAsync(
            new PzHost(), _work, new RunRequest { Mode = RunMode.Sandbox, All = true, Slice = 10 })).Value!.Report!;

        Assert.Equal(plan.EffectsHash, EffectsHasher.Hash(sandbox.Effects.HashInputs));
    }

    [Fact]
    public async Task Plan_json_carries_effects_and_the_same_hash()
    {
        var session = Open(new PzHost(), _work);
        var planned = await session.PlanAsync(new PlanOptions(All: true), CancellationToken.None);
        session.WritePlan(planned.Value!);
        var json = File.ReadAllText(Path.Combine(_work, ".pz", "target", "plan.json"));

        using var doc = System.Text.Json.JsonDocument.Parse(json);
        Assert.Equal(planned.Value!.EffectsHash, doc.RootElement.GetProperty("effectsHash").GetString());
        Assert.Equal(planned.Value.Effects.Count, doc.RootElement.GetProperty("effects").GetArrayLength());
        Assert.DoesNotContain(_work, json, StringComparison.Ordinal);
    }

    // ---- no policy: nothing changes ----

    [Fact]
    public async Task With_no_policy_a_plan_has_no_decisions_and_a_run_needs_no_approval()
    {
        Assert.Empty((await PlanAsync(_work)).PolicyDecisions);
        var outcome = (await RunAsync(new PzHost(), _work, new RunRequest { All = true })).Value!;
        Assert.Equal(RunExit.Succeeded, outcome.Exit);
    }

    [Fact]
    public async Task An_all_allow_policy_behaves_like_no_policy()
    {
        Policy("environments:\n  prod:\n    agent:\n      run: real\n      connections: { read: [\"*\"], write: [\"*\"] }\n");
        var outcome = (await RunAsync(new PzHost(), _work, new RunRequest { All = true }, "prod", PolicyActor.Agent)).Value!;
        Assert.Equal(RunExit.Succeeded, outcome.Exit);
        Assert.Empty((await PlanAsync(_work, "prod", PolicyActor.Agent)).PolicyDecisions);
    }

    // ---- scope, connections, approval ----

    [Fact]
    public async Task A_run_scope_of_sandbox_refuses_a_real_run_before_anything_is_read_and_allows_a_sandbox()
    {
        Policy(AgentSandboxOnly);
        var counts = new Counts();
        var host = CountingHost(counts);
        var outBefore = Tree(Path.Combine(_work, "out"));

        var refused = await RunAsync(host, _work, new RunRequest { All = true }, "prod", PolicyActor.Agent);

        Assert.Equal(RunExit.Refused, refused.Value!.Exit);
        Assert.Contains(refused.Errors, e => e.Code == PzErrorCode.PolicyRunScopeDenied);
        Assert.Equal(0, counts.SourceOpens);
        Assert.Equal(0, counts.SinkOpens);
        Assert.Equal(outBefore, Tree(Path.Combine(_work, "out")));
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "runs")));

        var sandbox = await RunAsync(
            host, _work, new RunRequest { Mode = RunMode.Sandbox, All = true, Slice = 5 }, "prod", PolicyActor.Agent);
        Assert.Equal(RunExit.Succeeded, sandbox.Value!.Exit);
    }

    [Fact]
    public async Task The_same_policy_does_not_bind_a_human_or_another_environment()
    {
        Policy(AgentSandboxOnly);
        Assert.Equal(RunExit.Succeeded,
            (await RunAsync(new PzHost(), _work, new RunRequest { All = true }, "prod", PolicyActor.Human)).Value!.Exit);
        Assert.Equal(RunExit.Succeeded,
            (await RunAsync(new PzHost(), _work, new RunRequest { All = true }, "dev", PolicyActor.Agent)).Value!.Exit);
    }

    [Fact]
    public async Task A_run_scope_of_none_refuses_a_sandbox_too()
    {
        Policy("environments:\n  default:\n    agent:\n      run: none\n");
        var outcome = await RunAsync(
            new PzHost(), _work, new RunRequest { Mode = RunMode.Sandbox, All = true }, actor: PolicyActor.Agent);
        Assert.Equal(RunExit.Refused, outcome.Value!.Exit);
        Assert.Contains(outcome.Errors, e => e.Code == PzErrorCode.PolicyRunScopeDenied);
    }

    [Fact]
    public async Task Connection_globs_are_checked_for_reads_and_writes_across_the_compiled_dag()
    {
        Policy("environments:\n  prod:\n    human:\n      connections: { read: [\"raw\"], write: [\"nope_*\"] }\n");
        var counts = new Counts();

        var denied = await RunAsync(CountingHost(counts), _work, new RunRequest { All = true }, "prod");

        Assert.Equal(RunExit.Refused, denied.Value!.Exit);
        var message = string.Join("\n", denied.Errors.Where(e => e.Code == PzErrorCode.PolicyConnectionDenied).Select(e => e.Message));
        Assert.Contains("'lake'", message, StringComparison.Ordinal);
        Assert.DoesNotContain("'raw'", message, StringComparison.Ordinal);
        Assert.Equal(0, counts.SourceOpens + counts.SinkOpens);

        Policy("environments:\n  prod:\n    human:\n      connections: { read: [\"r*\"], write: [\"l*\"] }\n");
        Assert.Equal(RunExit.Succeeded,
            (await RunAsync(new PzHost(), _work, new RunRequest { All = true }, "prod")).Value!.Exit);
    }

    [Fact]
    public async Task An_approval_strategy_needs_a_matching_approved_plan_and_names_the_hash()
    {
        Policy("environments:\n  prod:\n    human:\n      approval: [replace]\n");
        var plan = await PlanAsync(_work, "prod");
        Assert.Contains(plan.PolicyDecisions, d => d.Verdict == Verdict.NeedsApproval && d.Subject == "replace");
        var counts = new Counts();

        var refused = await RunAsync(CountingHost(counts), _work, new RunRequest { All = true }, "prod");

        Assert.Equal(RunExit.Refused, refused.Value!.Exit);
        var error = Assert.Single(refused.Errors);
        Assert.Equal(PzErrorCode.PolicyApprovalRequired, error.Code);
        Assert.Contains(plan.EffectsHash, error.Message, StringComparison.Ordinal);
        Assert.Equal(0, counts.SourceOpens + counts.SinkOpens);

        var events = new StringWriter();
        var approved = await RunAsync(
            new PzHost(), _work, new RunRequest { All = true, ApprovedPlan = plan.EffectsHash }, "prod", events: events);
        Assert.Equal(RunExit.Succeeded, approved.Value!.Exit);
        Assert.Contains($"\"approvedPlan\":\"{plan.EffectsHash}\"", events.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_mismatched_approved_plan_is_refused_reads_nothing_and_leaves_targets_and_state_alone()
    {
        var first = await RunAsync(new PzHost(), _work, new RunRequest { All = true });
        Assert.Equal(RunExit.Succeeded, first.Value!.Exit);
        var plan = await PlanAsync(_work);
        var outBefore = Tree(Path.Combine(_work, "out"));
        var stateBefore = Tree(Path.Combine(_work, ".pz", "state"));
        var runsBefore = Directory.GetDirectories(Path.Combine(_work, ".pz", "runs")).Length;

        SwitchOrderTotalsToAppend();
        var counts = new Counts();

        var refused = await RunAsync(CountingHost(counts), _work, new RunRequest { All = true, ApprovedPlan = plan.EffectsHash });

        Assert.Equal(RunExit.Refused, refused.Value!.Exit);
        var error = Assert.Single(refused.Errors);
        Assert.Equal(PzErrorCode.PolicyApprovedPlanMismatch, error.Code);
        Assert.Contains("nothing was read or written", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(_work, error.Message, StringComparison.Ordinal);
        Assert.Equal(0, counts.SourceOpens);
        Assert.Equal(0, counts.SinkOpens);
        Assert.Equal(outBefore, Tree(Path.Combine(_work, "out")));
        Assert.Equal(stateBefore, Tree(Path.Combine(_work, ".pz", "state")));
        Assert.Equal(runsBefore, Directory.GetDirectories(Path.Combine(_work, ".pz", "runs")).Length);
    }

    [Fact]
    public async Task An_approved_plan_is_honoured_without_any_policy_and_a_matching_one_runs()
    {
        var plan = await PlanAsync(_work);
        var ok = await RunAsync(new PzHost(), _work, new RunRequest { All = true, ApprovedPlan = plan.EffectsHash });
        Assert.Equal(RunExit.Succeeded, ok.Value!.Exit);

        var bad = await RunAsync(new PzHost(), _work, new RunRequest { All = true, ApprovedPlan = "sha256:00" });
        Assert.Equal(RunExit.Refused, bad.Value!.Exit);
        Assert.Equal(PzErrorCode.PolicyApprovedPlanMismatch, Assert.Single(bad.Errors).Code);
    }

    [Fact]
    public async Task An_agents_approved_plan_needs_a_recorded_unexpired_approval_a_humans_does_not()
    {
        var plan = await PlanAsync(_work);
        var counts = new Counts();
        var outBefore = Tree(Path.Combine(_work, "out"));

        var raw = await RunAsync(
            CountingHost(counts), _work, new RunRequest { All = true, ApprovedPlan = plan.EffectsHash }, actor: PolicyActor.Agent);
        Assert.Equal(RunExit.Refused, raw.Value!.Exit);
        var error = Assert.Single(raw.Errors);
        Assert.Equal(PzErrorCode.PolicyApprovalNotRecorded, error.Code);
        Assert.Contains("pz approve " + plan.EffectsHash, error.Hint ?? error.Message, StringComparison.Ordinal);
        Assert.Equal(0, counts.SourceOpens + counts.SinkOpens);
        Assert.Equal(outBefore, Tree(Path.Combine(_work, "out")));

        var clock = new FixedClock(DateTimeOffset.UtcNow);
        ApprovalStore.Write(_work, plan.EffectsHash, "human:test", "reviewed", clock, TimeSpan.FromHours(1));
        Assert.True(ApprovalStore.IsApproved(_work, plan.EffectsHash, clock));
        clock.Now += TimeSpan.FromHours(2);
        Assert.False(ApprovalStore.IsApproved(_work, plan.EffectsHash, clock));

        var expired = await RunAsync(
            new PzHost(new HostOptions { Time = clock }), _work,
            new RunRequest { All = true, ApprovedPlan = plan.EffectsHash }, actor: PolicyActor.Agent);
        Assert.Equal(PzErrorCode.PolicyApprovalNotRecorded, Assert.Single(expired.Errors).Code);

        clock.Now -= TimeSpan.FromHours(2);
        var approved = await RunAsync(
            new PzHost(new HostOptions { Time = clock }), _work,
            new RunRequest { All = true, ApprovedPlan = plan.EffectsHash }, actor: PolicyActor.Agent);
        Assert.Equal(RunExit.Succeeded, approved.Value!.Exit);

        Assert.True(ApprovalStore.Revoke(_work, plan.EffectsHash));
        Assert.False(ApprovalStore.IsApproved(_work, plan.EffectsHash, clock));

        var human = await RunAsync(new PzHost(), _work, new RunRequest { All = true, ApprovedPlan = plan.EffectsHash });
        Assert.Equal(RunExit.Succeeded, human.Value!.Exit);
    }

    [Fact]
    public void An_approval_record_is_byte_stable_and_only_a_canonical_hash_names_a_file()
    {
        var hash = "sha256:" + new string('a', 64);
        var clock = new FixedClock(new DateTimeOffset(2026, 12, 18, 10, 0, 0, TimeSpan.Zero));
        ApprovalStore.Write(_work, hash, "human:ana", "ok", clock, TimeSpan.FromHours(24));
        var bytes = File.ReadAllText(Path.Combine(ApprovalStore.DirectoryOf(_work), new string('a', 64) + ".json"));
        Assert.Equal(
            "{\"hash\":\"" + hash + "\",\"approvedBy\":\"human:ana\",\"note\":\"ok\"," +
            "\"createdAt\":\"2026-12-18T10:00:00Z\",\"expiresAt\":\"2026-12-19T10:00:00Z\"}\n", bytes);
        Assert.Null(ApprovalStore.Canonical("sha256:../../x"));
        Assert.Null(ApprovalStore.Canonical("sha256:00"));
        Assert.Equal(hash, ApprovalStore.Canonical(new string('A', 64)));
    }

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = now;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    [Fact]
    public async Task A_sandbox_run_never_needs_approval()
    {
        Policy("environments:\n  default:\n    human:\n      approval: [replace, merge, append, full_refresh]\n");
        var outcome = await RunAsync(new PzHost(), _work, new RunRequest { Mode = RunMode.Sandbox, All = true, Slice = 5 });
        Assert.Equal(RunExit.Succeeded, outcome.Value!.Exit);
    }

    // ---- budgets ----

    [Fact]
    public async Task A_write_budget_fails_the_node_that_crosses_it_with_PZ0624()
    {
        Policy("environments:\n  default:\n    human:\n      budgets: { max_rows_written: 1 }\n");
        var outcome = (await RunAsync(new PzHost(), _work, new RunRequest { All = true })).Value!;

        Assert.Equal(RunExit.NodeFailures, outcome.Exit);
        Assert.Contains(outcome.Nodes, n => n.Error?.Code == PzErrorCode.PolicyBudgetExceeded);
    }

    // ---- environment resolution and parsing ----

    [Fact]
    public void An_unlisted_environment_falls_back_with_a_notice_and_strict_env_refuses_it()
    {
        Policy("environments:\n  default:\n    agent:\n      run: sandbox\n");
        var messages = new List<HostMessage>();
        var opened = new PzHost().Open(_work, new OpenOptions(OnMessage: messages.Add, Environment: "prdo"));
        Assert.True(opened.Ok);
        Assert.Contains(messages, m => m.Kind == HostMessageKind.Notice && m.Text.Contains("'prdo'", StringComparison.Ordinal));

        Policy("strict_env: true\nenvironments:\n  prod:\n    agent:\n      run: sandbox\n");
        var strict = new PzHost().Open(_work, new OpenOptions(Environment: "prdo"));
        Assert.False(strict.Ok);
        Assert.Equal(PzErrorCode.PolicyConnectionDenied, Assert.Single(strict.Errors).Code);
    }

    [Fact]
    public void A_malformed_policy_stops_open_instead_of_allowing_everything()
    {
        Policy("environments:\n  prod:\n    agent:\n      run: whenever\n");
        var opened = new PzHost().Open(_work);
        Assert.False(opened.Ok);
        Assert.All(opened.Errors, e => Assert.Equal(PzErrorCode.PolicyInvalid, e.Code));
    }

    [Fact]
    public void PZ_ENV_and_PZ_ACTOR_select_the_rules_when_no_option_does()
    {
        var env = new Dictionary<string, string> { ["PZ_ENV"] = "prod", ["PZ_ACTOR"] = "agent" };
        Policy(AgentSandboxOnly);
        var errors = new List<PzError>();
        var scope = PolicyScopes.Resolve(_work, null, null, env, errors, out _);
        Assert.Empty(errors);
        Assert.Equal("prod", scope.Environment);
        Assert.Equal(PolicyActor.Agent, scope.Actor);
        Assert.Equal(PolicyRunScope.Sandbox, scope.Rules!.Run);

        var explicitHuman = PolicyScopes.Resolve(_work, "prod", PolicyActor.Human, env, errors, out _);
        Assert.Null(explicitHuman.Rules);
    }

    [Fact]
    public void Approval_kinds_cover_state_ops_and_the_state_policy_gate_matches_the_hash()
    {
        Policy("environments:\n  default:\n    human:\n      approval: [state_rollback]\n");
        var needs = StatePolicy.Evaluate(_work, null, null, "rollback", "raw.orders", null);
        Assert.Equal(PzErrorCode.PolicyApprovalRequired, Assert.Single(needs.Errors).Code);
        Assert.Empty(StatePolicy.Evaluate(_work, null, null, "rollback", "raw.orders", needs.EffectsHash).Errors);
        Assert.Equal(PzErrorCode.PolicyApprovedPlanMismatch,
            Assert.Single(StatePolicy.Evaluate(_work, null, null, "clear", "raw.orders", needs.EffectsHash).Errors).Code);
        Assert.Empty(StatePolicy.Evaluate(_work, null, null, "clear", "raw.orders", null).Errors);
    }

    // ---- counting connectors ----

    private sealed class CountingSource(ISourceConnector inner, Counts counts) : ISourceConnector
    {
        public ConnectorInfo Info => inner.Info;

        public ConnectorCapabilities Capabilities => inner.Capabilities;

        public string ConnectionConfigSchema => inner.ConnectionConfigSchema;

        public string DatasetConfigSchema => inner.DatasetConfigSchema;

        public ValueTask<ValidationResult> ValidateAsync(ConnectorConfig config, CancellationToken ct) =>
            inner.ValidateAsync(config, ct);

        public ValueTask<ConnectionCheck> CheckConnectionAsync(ConnectorConfig config, CancellationToken ct) =>
            inner.CheckConnectionAsync(config, ct);

        public ValueTask<ISource> OpenAsync(ConnectorConfig config, CancellationToken ct)
        {
            Interlocked.Increment(ref counts.SourceOpens);
            return inner.OpenAsync(config, ct);
        }
    }

    private sealed class CountingSink(ISinkConnector inner, Counts counts) : ISinkConnector
    {
        public ConnectorInfo Info => inner.Info;

        public ConnectorCapabilities Capabilities => inner.Capabilities;

        public string ConnectionConfigSchema => inner.ConnectionConfigSchema;

        public string DatasetConfigSchema => inner.DatasetConfigSchema;

        public ValueTask<ValidationResult> ValidateAsync(ConnectorConfig config, CancellationToken ct) =>
            inner.ValidateAsync(config, ct);

        public ValueTask<ConnectionCheck> CheckConnectionAsync(ConnectorConfig config, CancellationToken ct) =>
            inner.CheckConnectionAsync(config, ct);

        public ValueTask<ISink> OpenAsync(ConnectorConfig config, CancellationToken ct)
        {
            Interlocked.Increment(ref counts.SinkOpens);
            return inner.OpenAsync(config, ct);
        }
    }
}
