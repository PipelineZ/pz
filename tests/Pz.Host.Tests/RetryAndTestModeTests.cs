using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Rendering;

namespace Pz.Host.Tests;

/// <summary>`pz test` (<see cref="RunMode.Test"/>) and `pz retry` (<see cref="ProjectSession.PlanRetryAsync"/> +
/// <see cref="RunRequest.Retry"/>) through the host: what they refuse, what they leave alone, what they say as data.
/// Each fact writes a small localfiles project (a csv read by one pipeline, one check, no sink) so the state files
/// compared are real ones.</summary>
// Console.Out/Error are process-global; the tests that swap them cannot overlap with anything else that writes.
[Collection("console-serialized")]
public sealed class RetryAndTestModeTests : IDisposable
{
    private const string FakeRunId = "99999999T999999999Z-fake";

    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-retry-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string WriteProject(
        string projectExtra = "", bool incremental = false, bool checks = true, string? sql = null, bool contract = false)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), """
            name: host_retry_test
            version: 0.1.0
            connectors:
              - package: Pz.Connector.LocalFiles
                version: 0.1.0
            engine:
              threads: 1

            """ + projectExtra);

        var read = incremental || contract
            ? "        columns:\n          id: bigint\n          customer: varchar\n          amount: double\n"
            : "";
        if (incremental)
        {
            read += "        sync:\n          mode: incremental\n          cursor: id\n";
        }

        File.WriteAllText(Path.Combine(dir, "connections.yml"),
            "files:\n  connector: localfiles\n  root: data\n  entities:\n    orders:\n      read:\n" +
            "        path: orders.csv\n        format: csv\n" + read);
        File.WriteAllText(Path.Combine(dir, "pipelines", "stg_orders.sql"),
            (sql ?? "select id, customer, amount from {{ source('files', 'orders') }}") + "\n");
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\nmaterialization: table\n" + (checks ? "checks:\n  - unique: [id]\n" : ""));
        WriteOrders(dir, "id,customer,amount\n1,alice,10\n2,bob,20\n");
        return dir;
    }

    private static void WriteOrders(string dir, string csv)
    {
        Directory.CreateDirectory(Path.Combine(dir, "data"));
        File.WriteAllText(Path.Combine(dir, "data", "orders.csv"), csv);
    }

    private static ProjectSession Open(PzHost host, string dir)
    {
        var opened = host.Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        return session;
    }

    private static async Task<HostResult<RunOutcome>> RunAllAsync(string dir, RunRequest? request = null)
    {
        await using var session = Open(new PzHost(), dir);
        return await session.RunAsync(request ?? new RunRequest { All = true }, null, CancellationToken.None);
    }

    private static Dictionary<string, byte[]> StateFiles(string dir)
    {
        var state = Path.Combine(dir, ".pz", "state");
        return Directory.Exists(state)
            ? Directory.GetFiles(state).ToDictionary(f => Path.GetFileName(f), File.ReadAllBytes)
            : [];
    }

    /// <summary>A run in the shape a crashed or failed one leaves behind: `retry` reads it from the local store.</summary>
    private static void WriteFakePriorRun(string dir, string status, params (string Id, string Name, string Status)[] nodes)
    {
        var runDir = Path.Combine(dir, ".pz", "runs", FakeRunId);
        Directory.CreateDirectory(runDir);
        var nodesJson = string.Join(",", nodes.Select(n =>
            $$"""{"id":"{{n.Id}}","kind":"SourceLoad","name":"{{n.Name}}","status":"{{n.Status}}","rows":0,"durationMs":0,"error":null}"""));
        File.WriteAllText(Path.Combine(runDir, "run_results.json"),
            $$"""{"version":1,"runId":"{{FakeRunId}}","status":"{{status}}","startedAt":"2026-01-01T00:00:00.000Z","nodes":[{{nodesJson}}]}""");
    }

    private static string SourceLoadId(string dir)
    {
        var session = Open(new PzHost(), dir);
        return session.Compile(new CompileOptions(Anchor: true)).Value!.Dag.Nodes
            .First(n => n.Kind == Pz.Core.Dag.NodeKind.SourceLoad).Id.Value;
    }

    private static async Task<T> WithThrowingConsole<T>(Func<Task<T>> body)
    {
        var originalOut = Console.Out;
        var originalErr = Console.Error;
        Console.SetOut(new ThrowingWriter());
        Console.SetError(new ThrowingWriter());
        try
        {
            return await body();
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }
    }

    [Fact]
    public async Task A_test_run_writes_nothing_to_the_console()
    {
        var dir = WriteProject();

        var result = await WithThrowingConsole(() => RunAllAsync(dir, new RunRequest { Mode = RunMode.Test }));

        Assert.True(result.Ok, string.Join("; ", result.Errors));
        Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
        Assert.Contains(result.Value.Nodes, n => n.Kind == Pz.Core.Dag.NodeKind.Check);
    }

    [Fact]
    public async Task A_retry_plan_and_its_run_write_nothing_to_the_console()
    {
        var dir = WriteProject();
        WriteFakePriorRun(dir, "completed_with_failures", (SourceLoadId(dir), "src_files__orders", "failed"));

        var result = await WithThrowingConsole(async () =>
        {
            await using var session = Open(new PzHost(), dir);
            var planned = await session.PlanRetryAsync(new RetryOptions(FullRefresh: false), CancellationToken.None);
            Assert.True(planned.Ok, string.Join("; ", planned.Errors));
            return await session.RunAsync(
                new RunRequest { Retry = planned.Value!.Plan }, null, CancellationToken.None);
        });

        Assert.True(result.Ok, string.Join("; ", result.Errors));
        Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
        Assert.Contains(result.Value.Nodes, n => n.Kind == Pz.Core.Dag.NodeKind.SourceLoad);
    }

    [Fact]
    public async Task Test_mode_advances_nothing_sweeps_nothing_and_writes_no_plan()
    {
        // An incremental dataset with no sink downstream: a run advances its watermark on the source's success
        // alone, which is exactly what a test must not do.
        var dir = WriteProject(projectExtra: "retention:\n  keep_last: 1\n", incremental: true);
        Assert.True((await RunAllAsync(dir)).Ok);
        var firstRunDir = Assert.Single(Directory.GetDirectories(Path.Combine(dir, ".pz", "runs")));
        var before = StateFiles(dir);
        Assert.Contains("watermarks.json", before.Keys);
        var planPath = Path.Combine(dir, ".pz", "target", "plan.json");
        Assert.True(File.Exists(planPath));
        File.Delete(planPath);
        WriteOrders(dir, "id,customer,amount\n1,alice,10\n2,bob,20\n3,carol,30\n4,dave,40\n");

        var result = await RunAllAsync(dir, new RunRequest { Mode = RunMode.Test });

        Assert.True(result.Ok, string.Join("; ", result.Errors));
        var after = StateFiles(dir);
        Assert.Equal(before.Keys.Order(), after.Keys.Order());
        foreach (var (name, bytes) in before)
        {
            Assert.Equal(bytes, after[name]);
        }

        Assert.False(File.Exists(planPath));
        // keep_last: 1 would have swept the first run's staging database had a retention sweep run.
        Assert.True(File.Exists(Path.Combine(firstRunDir, "staging.duckdb")));
        var testRunDir = Path.Combine(dir, ".pz", "runs", result.Value!.RunId!);
        Assert.Contains("\"command\":\"test\"", File.ReadAllText(Path.Combine(testRunDir, "run_results.json")));
    }

    [Fact]
    public async Task A_test_of_a_project_with_no_checks_has_nothing_to_run_and_makes_no_run_directory()
    {
        var dir = WriteProject(checks: false);

        var result = await RunAllAsync(dir, new RunRequest { Mode = RunMode.Test });

        Assert.True(result.Ok);
        Assert.Equal(RunExit.NothingToRun, result.Value!.Exit);
        Assert.Equal("no checks defined", result.Value.Note);
        Assert.Null(result.Value.RunId);
        Assert.Empty(result.Value.Nodes);
        Assert.False(Directory.Exists(Path.Combine(dir, ".pz", "runs")));
    }

    [Fact]
    public async Task A_test_of_a_broken_pipeline_is_refused_before_any_run_directory()
    {
        var dir = WriteProject(sql: "select id, no_such_column from {{ source('files', 'orders') }}", contract: true);

        var result = await RunAllAsync(dir, new RunRequest { Mode = RunMode.Test });

        Assert.False(result.Ok);
        Assert.Equal(RunExit.Refused, result.Value!.Exit);
        Assert.NotEmpty(result.Errors);
        Assert.False(Directory.Exists(Path.Combine(dir, ".pz", "runs")));
    }

    [Fact]
    public async Task Retry_planning_refuses_when_there_is_no_prior_run()
    {
        await using var session = Open(new PzHost(), WriteProject());

        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.False(planned.Ok);
        Assert.Null(planned.Value);
        var error = Assert.Single(planned.Errors);
        Assert.Equal(PzErrorCode.NoPriorRun, error.Code);
        Assert.Equal("no prior run found under .pz/runs — run 'pz run' first", error.Message);
    }

    [Theory]
    [InlineData("running", PzErrorCode.PriorRunIncomplete, "prior run was interrupted (1 node(s) recorded before it stopped); re-run 'pz run'")]
    [InlineData("fatal", PzErrorCode.PriorRunFatal, "prior run ended fatally; re-run 'pz run'")]
    public async Task Retry_planning_refuses_a_prior_run_that_is_not_retryable(string status, string code, string message)
    {
        var dir = WriteProject();
        WriteFakePriorRun(dir, status, (SourceLoadId(dir), "src_files__orders", "success"));
        await using var session = Open(new PzHost(), dir);

        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.False(planned.Ok);
        var error = Assert.Single(planned.Errors);
        Assert.Equal(code, error.Code);
        Assert.Equal(message, error.Message);
    }

    [Fact]
    public async Task Retry_planning_says_nothing_to_retry_after_a_success_as_a_result_not_an_error()
    {
        var dir = WriteProject();
        var first = await RunAllAsync(dir);
        Assert.True(first.Ok);
        await using var session = Open(new PzHost(), dir);

        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.True(planned.Ok);
        Assert.Null(planned.Value!.Plan);
        Assert.Equal($"nothing to retry (run {first.Value!.RunId} succeeded)", planned.Value.NothingToRetry);
        Assert.Empty(planned.Value.ChangedNodeNotices);
    }

    [Fact]
    public async Task Retry_planning_carries_the_changed_node_notices_as_data_on_both_outcomes()
    {
        var dir = WriteProject();
        var live = SourceLoadId(dir);
        var messages = new List<HostMessage>();
        var opened = new PzHost().Open(dir, new OpenOptions(OnMessage: messages.Add));
        await using var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        var delivered = messages.Count;

        // Only a node that no longer exists: nothing to retry, but the stale node is said.
        WriteFakePriorRun(dir, "completed_with_failures", ("ghost-id", "ghost_node", "failed"));
        var changedOnly = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.True(changedOnly.Ok);
        Assert.Equal("nothing to retry (project changed)", changedOnly.Value!.NothingToRetry);
        Assert.Equal(
            ["note: ghost_node changed since the failed run; run 'pz run' for a full pass if needed"],
            changedOnly.Value.ChangedNodeNotices);

        // The stale node and a live one: a plan for the live one, the stale one still said.
        WriteFakePriorRun(
            dir, "completed_with_failures", ("ghost-id", "ghost_node", "failed"), (live, "src_files__orders", "skipped"));
        var both = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.True(both.Ok);
        Assert.Null(both.Value!.NothingToRetry);
        var plan = both.Value.Plan!;
        Assert.Equal(FakeRunId, plan.Prior.RunId);
        Assert.Equal([live], plan.Selection.Select(id => id.Value));
        Assert.Single(both.Value.ChangedNodeNotices);
        // Notices are data: none of it went through the session's message sink.
        Assert.Equal(delivered, messages.Count);
    }

    [Fact]
    public async Task Retry_planning_refuses_a_broken_pipeline_before_reading_any_prior_run()
    {
        var dir = WriteProject(sql: "select id, no_such_column from {{ source('files', 'orders') }}", contract: true);
        await using var session = Open(new PzHost(), dir);

        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);

        Assert.False(planned.Ok);
        Assert.NotEmpty(planned.Errors);
        Assert.DoesNotContain(planned.Errors, e => e.Code == PzErrorCode.NoPriorRun);
    }

    [Fact]
    public async Task A_state_config_exception_during_the_run_is_a_refusal_for_a_retry_and_fatal_for_a_run()
    {
        var dir = WriteProject();
        WriteFakePriorRun(dir, "completed_with_failures", (SourceLoadId(dir), "src_files__orders", "failed"));
        var thrown = new PzError(PzErrorCode.UnexpectedEngineFailure, "the state backend is unreachable", null, null, "check it");
        var host = new PzHost(new HostOptions
        {
            RegistryFactory = (_, _, _, _) => throw new PzConfigException(thrown),
        });
        await using var session = Open(host, dir);
        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);
        Assert.True(planned.Ok);

        var retry = await session.RunAsync(new RunRequest { Retry = planned.Value!.Plan }, null, CancellationToken.None);
        var run = await session.RunAsync(new RunRequest { All = true }, null, CancellationToken.None);

        Assert.Equal(RunExit.Refused, retry.Value!.Exit);
        Assert.Equal(Pz.Host.DiagnosticText.Format(Pz.Host.DiagnosticMapper.From(thrown)), Pz.Host.DiagnosticText.Format(Assert.Single(retry.Errors)));
        Assert.Equal(RunExit.Fatal, run.Value!.Exit);
        Assert.Single(run.Errors);
    }

    [Fact]
    public async Task Run_warnings_carry_schema_drift_under_warn_in_the_consoles_wording()
    {
        var dir = WriteProject(projectExtra: "on_source_drift: warn\n");
        Assert.True((await RunAllAsync(dir)).Ok);
        // amount stops being numeric: real drift against the accepted baseline.
        WriteOrders(dir, "id,customer,amount\n1,alice,N/A\n2,bob,N/A\n");

        var result = await RunAllAsync(dir);

        Assert.True(result.Ok);
        var warning = Assert.Single(result.Value!.RunWarnings);
        Assert.Equal(PzErrorCode.SchemaDrift, warning.Code);
        Assert.StartsWith("schema drift on files.orders (warn): retyped amount (", warning.Message);
        Assert.Equal("run 'pz schema accept' to accept the new schema, or fix the source", warning.Hint);
    }

    [Fact]
    public void Run_warnings_project_each_warning_event_and_ignore_drift_under_fail()
    {
        var collector = new RunWarningCollector();
        var at = DateTimeOffset.UnixEpoch;
        var change = new DriftChangePayload("added", "extra", null, null);

        collector.Observe(new SourceDriftDetectedEvent(at, "r", "n", "files", "orders", "fail", [change], [], ""));
        collector.Observe(new SourceDriftDetectedEvent(at, "r", "n", "files", "orders", "warn", [change], [], ""));

        var warning = Assert.Single(collector.Snapshot());
        Assert.Equal("schema drift on files.orders (warn): added extra", warning.Message);
    }

    [Fact]
    public async Task The_live_run_directory_is_found_while_a_run_holds_it_and_not_after()
    {
        var dir = WriteProject();
        Assert.Null(PzHost.FindLiveRunDir(dir));
        var seen = new List<string?>();
        await using var session = Open(new PzHost(), dir);

        var result = await session.RunAsync(
            new RunRequest { All = true },
            new RunObserver(() => new CallbackRenderer(() => seen.Add(PzHost.FindLiveRunDir(dir)))),
            CancellationToken.None);

        Assert.True(result.Ok);
        var runDir = Path.Combine(dir, ".pz", "runs", result.Value!.RunId!);
        Assert.NotEmpty(seen);
        Assert.All(seen, held => Assert.Equal(runDir, held));
        Assert.Null(PzHost.FindLiveRunDir(dir));
    }

    private sealed class CallbackRenderer(Action onRender) : IEventRenderer
    {
        public void Render(RunEvent evt) => onRender();
    }

    private sealed class ThrowingWriter : TextWriter
    {
        public override System.Text.Encoding Encoding => System.Text.Encoding.UTF8;

        public override void Write(char value) => throw new InvalidOperationException("Pz.Host wrote to the console");
    }
}
