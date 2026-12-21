using System.Text;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Profiling;

namespace Pz.Engine.Tests.Profiling;

/// <summary>Real-DuckDB coverage of what a profile computes and withholds, and the bound that keeps a profile from ever
/// failing a node. The running-time bound is tested through <see cref="IProfileRunner"/>: a runner that blocks until it
/// is cancelled and a delay that has already elapsed, so nothing waits on a clock.</summary>
public sealed class ProfileCollectorTests : IAsyncLifetime
{
    private const string Canary = "CANARY-9f3a1c-do-not-leak";

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-profile-tests", Guid.NewGuid().ToString("N"));
    private DuckSession _duck = null!;

    public async Task InitializeAsync()
    {
        Directory.CreateDirectory(_dir);
        _duck = DuckSession.Open(Path.Combine(_dir, "staging.duckdb"));
        await _duck.ExecuteAsync("create schema if not exists staging");
    }

    public async Task DisposeAsync()
    {
        await _duck.DisposeAsync();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private static ProfileRequest Request(IDuckSession duck, ProfileSpec spec, string[]? redacted = null,
        ProfileSettings? settings = null, string table = "t") =>
        new(duck, $"staging.\"{table}\"", spec, settings ?? new ProfileSettings(), redacted ?? []);

    private async Task<NodeProfile> ProfileAsync(ProfileSpec spec, string[]? redacted = null,
        ProfileSettings? settings = null) =>
        await new DuckProfileRunner().RunAsync(Request(_duck, spec, redacted, settings), CancellationToken.None);

    private static ProfileSpec Full(int topK = 10, int distinct = 50, long? sample = null,
        string[]? columns = null, string[]? exclude = null) =>
        new(ProfileMode.Full, columns, exclude, topK, distinct, sample);

    private async Task<NodeProfile> ProfileWithSecretsAsync(RunSecrets secrets) =>
        await new DuckProfileRunner().RunAsync(Request(_duck, Full()) with { Secrets = secrets }, CancellationToken.None);

    [Fact]
    public async Task A_run_secret_longer_than_the_cut_is_masked_whole_before_the_value_is_cut()
    {
        var secret = "S" + new string('x', DuckProfileRunner.MaxValueChars + 20);
        await _duck.ExecuteAsync($"create table staging.t as select '{secret}' as v from range(3)");

        var profile = await ProfileWithSecretsAsync(RunSecrets.Create([secret], maskAllLiterals: false));

        var column = Assert.Single(profile.Columns);
        foreach (var text in new[] { column.Min, column.Max, column.P50 }.Concat(column.TopK!.Select(t => t.Value)))
        {
            Assert.DoesNotContain("xxxxxxxx", text ?? "", StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task A_run_secret_across_the_cut_is_masked_whole_before_the_value_is_cut()
    {
        const string Secret = "straddle-secret-7c1e";
        var value = new string('a', DuckProfileRunner.MaxValueChars - 8) + Secret;
        await _duck.ExecuteAsync($"create table staging.t as select '{value}' as v from range(3)");

        var profile = await ProfileWithSecretsAsync(RunSecrets.Create([Secret], maskAllLiterals: false));

        var column = Assert.Single(profile.Columns);
        foreach (var text in new[] { column.Min, column.Max, column.P50 }.Concat(column.TopK!.Select(t => t.Value)))
        {
            Assert.DoesNotContain(Secret[..8], text ?? "", StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task A_numeric_column_holding_a_run_secret_loses_its_mean_too()
    {
        await _duck.ExecuteAsync("create table staging.t as select 48213907 as n from range(3)");

        var profile = await ProfileWithSecretsAsync(RunSecrets.Create(["48213907"], maskAllLiterals: false));

        var column = Assert.Single(profile.Columns);
        Assert.Null(column.Mean);
        Assert.DoesNotContain("48213907", System.Text.Json.JsonSerializer.Serialize(profile), StringComparison.Ordinal);
    }

    [Fact]
    public void The_run_side_mask_drops_a_mean_that_matches_a_run_secret()
    {
        var profile = new NodeProfile { Columns = [new NodeProfileColumn { Name = "n", Type = "INTEGER", Mean = 48213907 }] };

        var masked = NodeDiagnostics.MaskSecrets(profile, RunSecrets.Create(["48213907"], maskAllLiterals: false));

        Assert.Null(Assert.Single(masked.Columns).Mean);
    }

    [Fact]
    public async Task Basic_profile_of_an_empty_table_has_zero_rows_and_zero_nulls()
    {
        await _duck.ExecuteAsync("create table staging.t (a integer, b varchar)");

        var profile = await ProfileAsync(ProfileSpec.Of(ProfileMode.Basic));

        Assert.Equal(NodeProfile.StatusComputed, profile.Status);
        Assert.Equal(NodeProfile.ModeBasic, profile.Mode);
        Assert.Equal(0, profile.RowCount);
        Assert.Equal(["a", "b"], profile.Columns.Select(c => c.Name));
        Assert.All(profile.Columns, c =>
        {
            Assert.Equal(0, c.NullCount);
            Assert.Null(c.NullPct);
            Assert.Null(c.Min);
        });
    }

    [Fact]
    public async Task Basic_profile_counts_nulls_and_an_all_null_column_is_one_hundred_percent()
    {
        await _duck.ExecuteAsync(
            "create table staging.t as select i as id, case when i % 4 = 0 then null else i end as sparse, " +
            "null::varchar as empty from range(1, 9) r(i)");

        var profile = await ProfileAsync(ProfileSpec.Of(ProfileMode.Basic));

        Assert.Equal(8, profile.RowCount);
        Assert.Equal([0, 2, 8], profile.Columns.Select(c => c.NullCount));
        Assert.Equal([0.0, 25.0, 100.0], profile.Columns.Select(c => c.NullPct!.Value));
        Assert.All(profile.Columns, c => Assert.Null(c.Max));
    }

    [Fact]
    public async Task A_table_wider_than_the_column_cap_is_profiled_up_to_the_cap_and_says_so()
    {
        var columns = string.Join(", ", Enumerable.Range(0, ProfileSettings.MaxColumns + 5).Select(i => $"{i} as c{i}"));
        await _duck.ExecuteAsync($"create table staging.t as select {columns}");

        var profile = await ProfileAsync(ProfileSpec.Of(ProfileMode.Basic));

        Assert.Equal(ProfileSettings.MaxColumns, profile.Columns.Count);
        Assert.Equal("column_cap", profile.Reason);
        Assert.Equal(NodeProfile.StatusComputed, profile.Status);
    }

    [Fact]
    public async Task Columns_and_exclude_choose_what_is_profiled()
    {
        await _duck.ExecuteAsync("create table staging.t as select 1 as a, 2 as b, 3 as c");

        Assert.Equal(["a", "c"], (await ProfileAsync(Full(columns: ["C", "a"]))).Columns.Select(c => c.Name));
        Assert.Equal(["a", "c"], (await ProfileAsync(Full(exclude: ["b"]))).Columns.Select(c => c.Name));
    }

    [Fact]
    public async Task Full_profile_matches_hand_computed_values_for_every_scalar_type()
    {
        await _duck.ExecuteAsync("""
            create table staging.t as select
              i as n,
              (i * 1.5)::decimal(10,2) as d,
              (date '2024-01-01' + i::integer) as day,
              (timestamp '2024-01-01 00:00:00' + to_hours(i::integer)) as ts,
              'v' || (i % 3) as s,
              (i % 2 = 0) as b
            from range(1, 7) r(i)
            """);

        var profile = await ProfileAsync(Full());
        var by = profile.Columns.ToDictionary(c => c.Name);

        Assert.Equal(6, profile.RowCount);
        Assert.Equal(NodeProfile.ModeFull, profile.Mode);

        Assert.Equal("1", by["n"].Min);
        Assert.Equal("6", by["n"].Max);
        Assert.Equal(3.5, by["n"].Mean);
        Assert.Equal(6, by["n"].ApproxDistinct);

        Assert.Equal("1.50", by["d"].Min);
        Assert.Equal("9.00", by["d"].Max);
        Assert.Equal(5.25, by["d"].Mean);

        Assert.Equal("2024-01-02", by["day"].Min);
        Assert.Equal("2024-01-07", by["day"].Max);

        Assert.StartsWith("2024-01-01 01:00:00", by["ts"].Min, StringComparison.Ordinal);
        Assert.StartsWith("2024-01-01 06:00:00", by["ts"].Max, StringComparison.Ordinal);

        Assert.Equal("v0", by["s"].Min);
        Assert.Equal("v2", by["s"].Max);
        Assert.Equal(3, by["s"].ApproxDistinct);

        Assert.Equal("false", by["b"].Min);
        Assert.Equal("true", by["b"].Max);
    }

    [Fact]
    public async Task A_nested_column_gets_counts_only()
    {
        await _duck.ExecuteAsync(
            "create table staging.t as select [i, i + 1] as xs, {'k': i} as st, case when i = 1 then null else [i] end as maybe " +
            "from range(1, 4) r(i)");

        var profile = await ProfileAsync(Full());

        Assert.All(profile.Columns, c =>
        {
            Assert.Null(c.Min);
            Assert.Null(c.Max);
            Assert.Null(c.P50);
            Assert.Null(c.TopK);
            Assert.Null(c.Withheld);
        });
        Assert.Equal([0, 0, 1], profile.Columns.Select(c => c.NullCount));
    }

    [Fact]
    public async Task Top_values_are_reported_up_to_the_distinct_limit_and_not_beyond_it()
    {
        await _duck.ExecuteAsync(
            "create table staging.t as select 'c' || (i % 5) as five, 'u' || i as unique_values from range(1, 21) r(i)");

        var atLimit = (await ProfileAsync(Full(distinct: 5))).Columns.ToDictionary(c => c.Name);
        var below = (await ProfileAsync(Full(distinct: 4))).Columns.ToDictionary(c => c.Name);

        Assert.Equal(5, atLimit["five"].TopK!.Count);
        Assert.All(atLimit["five"].TopK!, v => Assert.Equal(4, v.Count));
        Assert.Equal(["c0", "c1", "c2", "c3", "c4"], atLimit["five"].TopK!.Select(v => v.Value));
        Assert.Null(atLimit["unique_values"].TopK);
        Assert.Null(below["five"].TopK);
    }

    [Fact]
    public async Task Top_k_limits_the_count_and_zero_turns_it_off()
    {
        await _duck.ExecuteAsync("create table staging.t as select 'c' || (i % 5) as five from range(1, 21) r(i)");

        Assert.Equal(2, (await ProfileAsync(Full(topK: 2))).Columns.Single().TopK!.Count);
        Assert.Null((await ProfileAsync(Full(topK: 0))).Columns.Single().TopK);
    }

    [Fact]
    public async Task Long_values_are_cut_to_sixty_four_characters()
    {
        await _duck.ExecuteAsync("create table staging.t as select repeat('x', 200) as s from range(1, 4) r(i)");

        var column = (await ProfileAsync(Full())).Columns.Single();

        Assert.Equal(DuckProfileRunner.MaxValueChars, column.Max!.Length);
        Assert.Equal(DuckProfileRunner.MaxValueChars, column.TopK!.Single().Value.Length);
    }

    [Fact]
    public async Task A_redacted_column_keeps_its_counts_and_loses_every_cell_value()
    {
        await _duck.ExecuteAsync(
            $"create table staging.t as select i as id, '{Canary}' || (i % 2) as secret, 'open' as status from range(1, 5) r(i)");

        var profile = await ProfileAsync(Full(), redacted: ["SECRET"]);
        var secret = profile.Columns.Single(c => c.Name == "secret");

        Assert.Equal(NodeProfileColumn.WithheldRedacted, secret.Withheld);
        Assert.Equal(0, secret.NullCount);
        Assert.Equal(2, secret.ApproxDistinct);
        Assert.Null(secret.Min);
        Assert.Null(secret.Max);
        Assert.Null(secret.P50);
        Assert.Null(secret.TopK);
        Assert.NotNull(profile.Columns.Single(c => c.Name == "status").TopK);

        // The canary must be absent from every serialization of the profile.
        var node = new RunResults
        {
            RunId = "r",
            Status = "success",
            Nodes = [new RunNodeResult { Id = "n", Kind = "Pipeline", Name = "t", Status = "success", Profile = profile }],
        };
        Assert.DoesNotContain(Canary, Encoding.UTF8.GetString(RunResultsJson.Write(node)), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_full_profile_over_the_row_cap_is_skipped_unless_a_sample_is_set()
    {
        await _duck.ExecuteAsync("create table staging.t as select i from range(1, 101) r(i)");
        var settings = new ProfileSettings(MaxRows: 50);

        var skipped = await ProfileAsync(Full(), settings: settings);
        var sampled = await ProfileAsync(Full(sample: 10), settings: settings);
        var basic = await ProfileAsync(ProfileSpec.Of(ProfileMode.Basic), settings: settings);

        Assert.Equal(NodeProfile.StatusSkipped, skipped.Status);
        Assert.Equal("row_cap", skipped.Reason);
        Assert.Equal(100, skipped.RowCount);
        Assert.Equal(NodeProfile.StatusComputed, sampled.Status);
        Assert.True(sampled.Sampled);
        Assert.Equal(100, sampled.RowCount);
        Assert.Equal(NodeProfile.StatusComputed, basic.Status);
    }

    // ---- the bound -------------------------------------------------------------------------------------------

    private sealed class FakeRunner(Func<ProfileRequest, CancellationToken, Task<NodeProfile>> run) : IProfileRunner
    {
        public Task<NodeProfile> RunAsync(ProfileRequest request, CancellationToken ct) => run(request, ct);
    }

    private static DagNode PipelineNode(ProfileSpec? spec, string[]? redacted = null, string materialization = "table") =>
        new(new NodeId("aaaaaaaaaaaaaaaa"), NodeKind.Pipeline, "t", [], null,
            new PipelineDef("t", "select 1", materialization, [], [], "pipelines/t.sql")
            {
                Profile = spec,
                RedactedColumns = redacted ?? [],
            });

    private static readonly ProfileSettings OptedIn = new(ProfileMode.Basic);

    [Fact]
    public async Task A_runner_that_outlives_the_timeout_is_cancelled_and_the_profile_is_skipped()
    {
        var cancelled = new TaskCompletionSource();
        var started = new TaskCompletionSource();
        var runner = new FakeRunner(async (_, ct) =>
        {
            started.SetResult();
            try { await Task.Delay(Timeout.Infinite, ct); }
            catch (OperationCanceledException) { cancelled.SetResult(); throw; }

            return new NodeProfile();
        });
        // The delay completes only once the runner is running, so the timeout fires with no clock involved.
        var collector = new ProfileCollector(runner, async (_, _) => await started.Task);

        var profile = await collector.CollectAsync(PipelineNode(null), OptedIn, _duck, CancellationToken.None);

        Assert.Equal(NodeProfile.StatusSkipped, profile!.Status);
        Assert.Equal("timeout", profile.Reason);
        await cancelled.Task;
    }

    [Fact]
    public async Task A_runner_that_throws_gives_a_skipped_profile_and_never_an_exception()
    {
        var collector = new ProfileCollector(
            new FakeRunner((_, _) => throw new InvalidOperationException("boom")), (_, ct) => Task.Delay(Timeout.Infinite, ct));

        var profile = await collector.CollectAsync(PipelineNode(null), OptedIn, _duck, CancellationToken.None);

        Assert.Equal(NodeProfile.StatusSkipped, profile!.Status);
        Assert.Equal("error", profile.Reason);
        Assert.DoesNotContain("boom", profile.Reason, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cancelling_the_run_propagates_instead_of_being_recorded_as_a_skip()
    {
        using var cts = new CancellationTokenSource();
        var collector = new ProfileCollector(
            new FakeRunner(async (_, ct) => { await Task.Delay(Timeout.Infinite, ct); return new NodeProfile(); }),
            (_, ct) => Task.Delay(Timeout.Infinite, ct));

        var pending = collector.CollectAsync(PipelineNode(null), OptedIn, _duck, cts.Token);
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
    }

    [Fact]
    public async Task Nothing_is_profiled_without_an_opt_in_for_a_view_or_when_disabled()
    {
        var calls = 0;
        var collector = new ProfileCollector(new FakeRunner((_, _) =>
        {
            calls++;
            return Task.FromResult(new NodeProfile());
        }));

        Assert.Null(await collector.CollectAsync(PipelineNode(null), new ProfileSettings(), _duck, CancellationToken.None));
        Assert.Null(await collector.CollectAsync(PipelineNode(ProfileSpec.Of(ProfileMode.Off)), OptedIn, _duck, CancellationToken.None));
        Assert.Null(await collector.CollectAsync(PipelineNode(ProfileSpec.Of(ProfileMode.Full), materialization: "view"),
            OptedIn, _duck, CancellationToken.None));
        Assert.Null(await collector.CollectAsync(PipelineNode(ProfileSpec.Of(ProfileMode.Full)),
            new ProfileSettings(ProfileMode.Full, Disabled: true), _duck, CancellationToken.None));
        Assert.Equal(0, calls);

        Assert.NotNull(await collector.CollectAsync(PipelineNode(ProfileSpec.Of(ProfileMode.Basic)), new ProfileSettings(),
            _duck, CancellationToken.None));
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task The_declared_redactions_of_the_node_reach_the_runner()
    {
        IReadOnlyCollection<string>? seen = null;
        var collector = new ProfileCollector(new FakeRunner((request, _) =>
        {
            seen = request.Redacted;
            return Task.FromResult(new NodeProfile());
        }));

        await collector.CollectAsync(PipelineNode(ProfileSpec.Of(ProfileMode.Full), ["email"]), OptedIn, _duck, CancellationToken.None);

        Assert.Equal(["email"], seen!);
    }

    // ---- a profile never fails the node -----------------------------------------------------------------------

    [Fact]
    public async Task The_executor_adds_the_profile_to_a_successful_node_and_publishes_the_event()
    {
        await _duck.ExecuteAsync("create table staging.t as select i, null::varchar as e from range(1, 4) r(i)");
        var events = new ProfileEvents();
        var ctx = new RunContext(_duck, new ConnectorRegistry(), new RunPaths(_dir, "run"), events)
        {
            Profile = new ProfileSettings(ProfileMode.Basic),
        };
        var node = PipelineNode(null);

        var result = await new KindDispatchingExecutor { ExecutorOverride = _ => new StubExecutor(NodeStatus.Success) }
            .ExecuteAsync(node, ctx, CancellationToken.None);

        Assert.Equal(NodeStatus.Success, result.Status);
        Assert.Equal(3, result.Profile!.RowCount);
        Assert.Equal([0, 3], result.Profile.Columns.Select(c => c.NullCount));
        Assert.Same(result.Profile, Assert.Single(events.Computed));
    }

    [Fact]
    public async Task A_profile_failure_leaves_the_node_successful()
    {
        // No staged table exists, so the real profile query fails: the node must still succeed.
        var ctx = new RunContext(_duck, new ConnectorRegistry(), new RunPaths(_dir, "run"), NullRunEvents.Instance)
        {
            Profile = new ProfileSettings(ProfileMode.Full),
        };

        var result = await new KindDispatchingExecutor { ExecutorOverride = _ => new StubExecutor(NodeStatus.Success) }
            .ExecuteAsync(PipelineNode(null), ctx, CancellationToken.None);

        Assert.Equal(NodeStatus.Success, result.Status);
        Assert.Null(result.Error);
        Assert.Equal(NodeProfile.StatusSkipped, result.Profile!.Status);
        Assert.Equal("error", result.Profile.Reason);
    }

    [Fact]
    public async Task Without_an_opt_in_the_result_and_the_events_are_untouched()
    {
        var events = new ProfileEvents();
        var ctx = new RunContext(_duck, new ConnectorRegistry(), new RunPaths(_dir, "run"), events);

        var result = await new KindDispatchingExecutor { ExecutorOverride = _ => new StubExecutor(NodeStatus.Success) }
            .ExecuteAsync(PipelineNode(null), ctx, CancellationToken.None);

        Assert.Null(result.Profile);
        Assert.Empty(events.Computed);
    }

    [Fact]
    public async Task A_failed_node_is_not_profiled()
    {
        var events = new ProfileEvents();
        var ctx = new RunContext(_duck, new ConnectorRegistry(), new RunPaths(_dir, "run"), events)
        {
            Profile = new ProfileSettings(ProfileMode.Basic),
        };

        var result = await new KindDispatchingExecutor { ExecutorOverride = _ => new StubExecutor(NodeStatus.Failed) }
            .ExecuteAsync(PipelineNode(null), ctx, CancellationToken.None);

        Assert.Null(result.Profile);
        Assert.Empty(events.Computed);
    }

    private sealed class StubExecutor(NodeStatus status) : INodeExecutor
    {
        public Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct) =>
            Task.FromResult(new NodeResult(node.Id, node.Kind, node.Name, status, 3, TimeSpan.Zero,
                status == NodeStatus.Failed ? new Pz.Core.Validation.PzError("PZ0501", "x", null, null, null) : null));
    }

    private sealed class ProfileEvents : IRunEvents
    {
        public List<NodeProfile> Computed { get; } = [];
        public void RunStarted(string runId, string projectName, int nodeCount) { }
        public void NodeStarted(DagNode node) { }
        public void NodeProgress(DagNode node, long rowsSoFar, long bytesSoFar, long batchesSoFar) { }
        public void RetryScheduled(DagNode node, int attempt, int maxAttempts, TimeSpan delay, string reason) { }
        public void BreakerStateChanged(string instance, string oldState, string newState, string trigger, TimeSpan coolDown) { }
        public void SourceDriftDetected(DagNode node, string connection, string entity, string policy,
            IReadOnlyList<Pz.Engine.State.SchemaDriftDiffer.Change> changes, IReadOnlyList<Pz.Engine.State.SchemaColumn> observed,
            string hintsHash) { }
        public void MergeKeyDuplicatesDetected(DagNode node, string output, IReadOnlyList<string> keys, long duplicateGroups,
            long extraRows) { }
        public void LossyIntegerInferenceDetected(DagNode node, string connection, string entity, IReadOnlyList<string> columns) { }
        public void AmbiguousDateInferenceDetected(DagNode node, string connection, string entity,
            IReadOnlyList<string> columns, string format) { }
        public void NodeCompleted(NodeResult result) { }
        public void RunCompleted(string runId, Pz.Engine.Dispatch.RunStatus status, int succeeded, int failed, int skipped,
            TimeSpan duration) { }
        public void ConnectorLog(string connection, string level, string message) { }
        public void ProfileComputed(DagNode node, NodeProfile profile) => Computed.Add(profile);
    }
}
