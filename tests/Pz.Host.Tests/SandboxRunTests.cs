using System.Security.Cryptography;
using Apache.Arrow;
using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Host.Tests;

/// <summary>`pz run --sandbox` (<see cref="RunMode.Sandbox"/>) through the host, on a copy of the shipped sample
/// project, whose sinks are localfiles: what the run leaves alone (the real sink directory byte for byte, state,
/// the real run root), what it writes (its own directory and report), and the structural proof that a real sink
/// connector is never opened.</summary>
[Collection("console-serialized")]
public sealed class SandboxRunTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-sandbox-tests", Guid.NewGuid().ToString("N"));

    public SandboxRunTests()
    {
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), _work);
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var dir in Directory.GetDirectories(from, "*", SearchOption.AllDirectories))
        {
            Directory.CreateDirectory(Path.Combine(to, Path.GetRelativePath(from, dir)));
        }

        foreach (var file in Directory.GetFiles(from, "*", SearchOption.AllDirectories))
        {
            File.Copy(file, Path.Combine(to, Path.GetRelativePath(from, file)), overwrite: true);
        }
    }

    private static ProjectSession Open(PzHost host, string dir)
    {
        var opened = host.Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        return session;
    }

    private static Task<HostResult<RunOutcome>> RunAsync(PzHost host, string dir, RunRequest request)
    {
        var session = Open(host, dir);
        return session.RunAsync(request, null, CancellationToken.None);
    }

    private static Dictionary<string, string> Tree(string dir, bool withTimes = false) =>
        Directory.Exists(dir)
            ? Directory.GetFiles(dir, "*", SearchOption.AllDirectories).ToDictionary(
                f => Path.GetRelativePath(dir, f).Replace('\\', '/'),
                f => Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(f))) +
                    (withTimes ? File.GetLastWriteTimeUtc(f).Ticks.ToString() : ""))
            : [];

    private static string[] Dirs(string dir) =>
        Directory.Exists(dir) ? [.. Directory.GetDirectories(dir).Select(Path.GetFileName).Order()!] : [];

    private static RunRequest Sandbox(int? slice = null, bool samples = true) =>
        new() { Mode = RunMode.Sandbox, All = true, Slice = slice, Samples = samples };

    [Fact]
    public async Task A_sandbox_run_leaves_the_real_sinks_state_and_run_root_alone_and_writes_its_own()
    {
        var host = new PzHost();
        var real = await RunAsync(host, _work, new RunRequest { All = true });
        Assert.Equal(RunExit.Succeeded, real.Value!.Exit);

        var outBefore = Tree(Path.Combine(_work, "out"), withTimes: true);
        var stateBefore = Tree(Path.Combine(_work, ".pz", "state"), withTimes: true);
        var runsBefore = Dirs(Path.Combine(_work, ".pz", "runs"));
        var targetBefore = Tree(Path.Combine(_work, ".pz", "target"), withTimes: true);
        Assert.NotEmpty(outBefore);

        var sandbox = await RunAsync(host, _work, Sandbox(slice: 10));

        Assert.True(sandbox.Ok, string.Join("; ", sandbox.Errors));
        var outcome = sandbox.Value!;
        Assert.Equal(RunExit.Succeeded, outcome.Exit);
        Assert.Equal(outBefore, Tree(Path.Combine(_work, "out"), withTimes: true));
        Assert.Equal(stateBefore, Tree(Path.Combine(_work, ".pz", "state"), withTimes: true));
        Assert.Equal(runsBefore, Dirs(Path.Combine(_work, ".pz", "runs")));
        Assert.Null(PzHost.FindLiveRunDir(_work));

        var runDir = Path.Combine(_work, ".pz", "sandbox", outcome.RunId!);
        Assert.True(File.Exists(Path.Combine(runDir, "sandbox.duckdb")));
        Assert.True(File.Exists(Path.Combine(runDir, "run_results.json")));
        Assert.Contains("\"command\":\"sandbox\"", File.ReadAllText(Path.Combine(runDir, "run_results.json")));
        Assert.Equal(targetBefore, Tree(Path.Combine(_work, ".pz", "target"), withTimes: true));

        var report = ChangeReportReader.Read(File.ReadAllBytes(Path.Combine(runDir, "change_report.json")));
        Assert.Equal(10, report.Slice);
        Assert.Equal(outcome.RunId, report.RunId);
        Assert.NotEmpty(report.Effects.Sinks);
        Assert.All(report.Effects.Sinks, s =>
        {
            Assert.Equal("success", s.Status);
            Assert.True(s.RowsWouldWrite <= 10);
            Assert.StartsWith("localfiles:lake/", s.RealTarget, StringComparison.Ordinal);
        });
        Assert.NotNull(report.Data.Samples);
        Assert.Equal(outcome.Report!.Effects.HashInputs.Count, report.Effects.HashInputs.Count);

        await using var db = DuckSession.OpenReadOnly(Path.Combine(runDir, "sandbox.duckdb"));
        var sink = report.Effects.Sinks.First(s => s.Output == "order_totals");
        var rows = await db.ScalarAsync<long>("select count(*) from \"lake__order_totals\"", CancellationToken.None);
        Assert.Equal(sink.RowsWouldWrite, rows);
        Assert.True(rows <= 10);
    }

    [Fact]
    public async Task Effects_hash_inputs_are_the_same_on_every_run_of_the_same_project()
    {
        var host = new PzHost();
        var first = (await RunAsync(host, _work, Sandbox(samples: false))).Value!.Report!;
        var second = (await RunAsync(host, _work, Sandbox(samples: false))).Value!.Report!;

        Assert.NotEmpty(first.Effects.HashInputs);
        Assert.Equal(
            Convert.ToHexString(SHA256.HashData(ChangeReportWriter.Write(Core(first)))),
            Convert.ToHexString(SHA256.HashData(ChangeReportWriter.Write(Core(second)))));
        Assert.Null(first.Data.Samples);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_sandbox_change_report_masks_pii_columns_whoever_started_the_run(bool ai)
    {
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "order_totals.yml"),
            "pipeline: order_totals\ncolumns:\n  - { name: customer_id, pii: true }\n");

        var request = Sandbox() with { Actor = ai ? Pz.Engine.Preview.ActorKind.Ai : Pz.Engine.Preview.ActorKind.Human };
        var sandbox = await RunAsync(new PzHost(), _work, request);

        Assert.True(sandbox.Ok, string.Join("; ", sandbox.Errors));
        var sample = Assert.Single(sandbox.Value!.Report!.Data.Samples!, s => s.Output == "order_totals");
        // The report is saved and read later by anyone, an AI actor included.
        Assert.Contains("customer_id", sample.Redacted);
    }

    private static ChangeReport Core(ChangeReport report) => new()
    {
        Effects = new ChangeEffects { HashInputs = report.Effects.HashInputs },
    };

    [Fact]
    public async Task No_real_sink_connector_is_opened_by_a_sandbox_but_is_by_a_real_run()
    {
        RecordingSinkConnector? recorder = null;
        var host = new PzHost(new HostOptions
        {
            RegistryFactory = (_, _, _, _) =>
            {
                var registry = BuiltinConnectors.CreateRegistry();
                recorder = new RecordingSinkConnector(registry.Sinks["localfiles"]);
                var swapped = new ConnectorRegistry();
                foreach (var (name, source) in registry.Sources)
                {
                    swapped.AddSource(name, source);
                }

                foreach (var (name, sink) in registry.Sinks)
                {
                    swapped.AddSink(name, name == "localfiles" ? recorder! : sink);
                }

                return Task.FromResult(new RegistryLease(swapped, null));
            },
        });

        var sandbox = await RunAsync(host, _work, Sandbox(slice: 5));
        Assert.Equal(RunExit.Succeeded, sandbox.Value!.Exit);
        Assert.Equal(0, recorder!.Opens);

        var real = await RunAsync(host, _work, new RunRequest { All = true });
        Assert.Equal(RunExit.Succeeded, real.Value!.Exit);
        Assert.True(recorder.Opens > 0);
    }

    [Fact]
    public async Task The_sink_guard_fails_a_write_that_was_not_redirected_before_any_connector_is_opened()
    {
        var recorder = new RecordingSinkConnector(BuiltinConnectors.CreateRegistry().Sinks["localfiles"]);
        var registry = new ConnectorRegistry();
        registry.AddSink("localfiles", recorder);
        var def = new SinkOutputDef(
            new ConnectionDef("lake", "localfiles", new Dictionary<string, object?> { ["root"] = "out" }, [], "connections.yml"),
            new OutputDef("order_totals", "order_totals", "replace", "strict", new Dictionary<string, object?>()));
        var node = new DagNode(new NodeId("n1"), NodeKind.SinkWrite, "lake.order_totals", [], null, def);
        await using var duck = DuckSession.Open(":memory:");
        var ctx = new RunContext(duck, registry, new RunPaths(_work, "r1"), NullRunEvents.Instance)
        {
            SandboxGuard = new SandboxSinkGuard(Path.Combine(_work, ".pz", "sandbox")),
        };

        var result = await new SinkWriteExecutor().ExecuteAsync(node, ctx, CancellationToken.None);

        Assert.Equal(NodeStatus.Failed, result.Status);
        Assert.Equal(PzErrorCode.SandboxEscape, result.Error!.Code);
        Assert.Equal(0, recorder.Opens);
    }

    [Fact]
    public async Task A_slice_outside_the_range_is_refused_with_a_code_and_makes_no_run_directory()
    {
        var host = new PzHost();
        foreach (var slice in new[] { 0, RunPolicy.MaxSandboxSlice + 1 })
        {
            var refused = await RunAsync(host, _work, Sandbox(slice));
            Assert.Equal(RunExit.Refused, refused.Value!.Exit);
            Assert.Equal(PzErrorCode.SandboxRequestInvalid, Assert.Single(refused.Errors).Code);
        }

        Assert.Empty(Dirs(Path.Combine(_work, ".pz", "sandbox")));
    }

    [Fact]
    public async Task A_failing_check_fails_the_sandbox_run_and_the_report_still_lists_it()
    {
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\nmaterialization: table\nchecks:\n  - unique: [status]\n");

        var outcome = (await RunAsync(new PzHost(), _work, Sandbox(slice: 10))).Value!;

        Assert.Equal(RunExit.NodeFailures, outcome.Exit);
        Assert.Contains(outcome.Report!.Data.Checks, c => c.Status == "failed");
    }

    private sealed class RecordingSinkConnector(ISinkConnector inner) : ISinkConnector
    {
        private int _opens;

        public int Opens => Volatile.Read(ref _opens);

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
            Interlocked.Increment(ref _opens);
            return inner.OpenAsync(config, ct);
        }
    }
}
