using System.Net.Http;
using System.Net.Sockets;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;

namespace Pz.Engine.Tests.Execution;

public class FailureClassTests
{
    [Fact]
    public void Connector_failure_carries_its_code_or_unspecified()
    {
        Assert.Equal("connector:rate_limited",
            FailureClass.Classify(new PzConnectorException("x", isTransient: true, code: "rate_limited")));
        Assert.Equal("connector:unspecified",
            FailureClass.Classify(new PzConnectorException("x", isTransient: false)));
    }

    [Fact]
    public void Connector_code_is_reduced_to_a_token_and_never_message_text()
    {
        var cls = FailureClass.Classify(new PzConnectorException("x", false, code: "Bad Code: secret=abc/def"));

        Assert.Equal("connector:bad_code__secret_abc_def", cls);
    }

    [Fact]
    public void Config_and_validation_failures_are_config()
    {
        var error = new PzError("PZ0100", "bad", null, null, null);

        Assert.Equal("config", FailureClass.Classify(new PzConfigException(error)));
        Assert.Equal("config", FailureClass.Classify(new PzValidationException([error])));
    }

    [Theory]
    [InlineData("Binder Error: column \"x\" not found\nLINE 1: select x", "duckdb:binder")]
    [InlineData("Conversion Error: Could not convert string 'abc' to INT64", "duckdb:conversion")]
    [InlineData("Constraint Error: Duplicate key", "duckdb:constraint")]
    [InlineData("Out of Memory Error: could not allocate", "duckdb:out_of_memory")]
    [InlineData("IO Error: no such file", "duckdb:io")]
    [InlineData("Something Odd Error: text with secrets", "duckdb")]
    [InlineData("no prefix at all", "duckdb")]
    public void DuckDb_failure_carries_its_error_type(string message, string expected) =>
        Assert.Equal(expected, FailureClass.Classify(Duck(message)));

    [Fact]
    public void DuckDb_failure_prefers_the_driver_error_type()
    {
        Assert.Equal("duckdb:out_of_memory",
            FailureClass.Classify(Duck("whatever", DuckDBErrorType.OutOfMemory)));
        Assert.Equal("duckdb:invalid_input",
            FailureClass.Classify(Duck("whatever", DuckDBErrorType.InvalidInput)));
    }

    [Fact]
    public void Plain_exception_kinds()
    {
        Assert.Equal("io", FailureClass.Classify(new IOException("x")));
        Assert.Equal("io", FailureClass.Classify(new UnauthorizedAccessException("x")));
        Assert.Equal("network", FailureClass.Classify(new HttpRequestException("x")));
        Assert.Equal("network", FailureClass.Classify(new SocketException()));
        Assert.Equal("timeout", FailureClass.Classify(new TimeoutException("x")));
        Assert.Equal("cancelled", FailureClass.Classify(new OperationCanceledException("x")));
        Assert.Equal("engine", FailureClass.Classify(new InvalidOperationException("x")));
    }

    [Fact]
    public void An_http_client_timeout_is_a_timeout_not_a_cancellation() =>
        Assert.Equal("timeout",
            FailureClass.Classify(new TaskCanceledException("x", new TimeoutException("y"))));

    [Fact]
    public void A_wrapper_does_not_hide_the_cause_and_the_outermost_recognised_type_wins()
    {
        var wrapped = new InvalidOperationException("outer", Duck("Binder Error: x"));
        Assert.Equal("duckdb:binder", FailureClass.Classify(wrapped));

        var aggregate = new AggregateException(new InvalidOperationException("a"), new IOException("b"));
        Assert.Equal("io", FailureClass.Classify(aggregate));

        var connectorOverDuck = new PzConnectorException("x", false, code: "write_failed",
            innerException: Duck("Binder Error: x"));
        Assert.Equal("connector:write_failed", FailureClass.Classify(connectorOverDuck));
    }

    [Fact]
    public void Failures_without_an_exception_are_classified_from_the_code_and_node()
    {
        var pipeline = Node(NodeKind.Pipeline);
        var check = Node(NodeKind.Check);

        Assert.Equal("timeout", FailureClass.ForError(pipeline, new PzError(PzErrorCode.NodeTimedOut, "m", null, null, null)));
        Assert.Equal("timeout", FailureClass.ForError(pipeline, new PzError(PzErrorCode.NodeUnresponsive, "m", null, null, null)));
        Assert.Equal("breaker_open", FailureClass.ForError(pipeline, new PzError(PzErrorCode.BreakerOpen, "m", null, null, null)));
        Assert.Equal("check", FailureClass.ForError(check, new PzError("PZ0300", "m", null, null, null)));
        Assert.Equal("engine", FailureClass.ForError(pipeline, new PzError("PZ0300", "m", null, null, null)));
    }

    [Fact]
    public void Fingerprint_is_stable_prefixed_and_independent_of_node_name_and_id()
    {
        var a = FailureClass.Fingerprint("PZ0501", "duckdb:binder", NodeKind.Pipeline, null);
        var b = FailureClass.Fingerprint("PZ0501", "duckdb:binder", NodeKind.Pipeline, null);

        Assert.Equal(a, b);
        Assert.Matches("^fp1:[0-9a-f]{16}$", a);
        Assert.NotEqual(a, FailureClass.Fingerprint("PZ0501", "duckdb:conversion", NodeKind.Pipeline, null));
        Assert.NotEqual(a, FailureClass.Fingerprint("PZ0502", "duckdb:binder", NodeKind.Pipeline, null));
        Assert.NotEqual(a, FailureClass.Fingerprint("PZ0501", "duckdb:binder", NodeKind.SinkWrite, null));
        Assert.NotEqual(a, FailureClass.Fingerprint("PZ0501", "duckdb:binder", NodeKind.Pipeline, "s3"));

        var node1 = Node(NodeKind.Pipeline, "one", "1111111111111111");
        var node2 = Node(NodeKind.Pipeline, "two", "2222222222222222");
        var error = new PzError("PZ0501", "m", null, null, null);
        Assert.Equal(
            FailureClass.Stamp(node1, Failed(node1, error)).ErrorFingerprint,
            FailureClass.Stamp(node2, Failed(node2, error)).ErrorFingerprint);
    }

    [Fact]
    public void Fingerprint_takes_the_connector_type_from_the_dag_definition()
    {
        var connection = new ConnectionDef("lake", "s3", new Dictionary<string, object?>(), [], "connections.yml");
        var output = new OutputDef("o", "p", "append", "fail", new Dictionary<string, object?>(), []);
        var node = new DagNode(new NodeId("3333333333333333"), NodeKind.SinkWrite, "lake.o", [], null,
            new SinkOutputDef(connection, output));
        var error = new PzError("PZ0501", "m", null, null, null);

        var stamped = FailureClass.Stamp(node, Failed(node, error));

        Assert.Equal(FailureClass.Fingerprint("PZ0501", "engine", NodeKind.SinkWrite, "s3"), stamped.ErrorFingerprint);
        Assert.Equal("s3", FailureClass.ConnectorTypeOf(node));
    }

    [Fact]
    public void Stamp_leaves_successes_alone_and_keeps_a_class_the_exception_path_set()
    {
        var node = Node(NodeKind.Pipeline);
        var success = new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Success, 1, TimeSpan.Zero, null);
        Assert.Same(success, FailureClass.Stamp(node, success));

        var failed = Failed(node, new PzError("PZ0501", "m", null, null, null)) with { ErrorClass = "io" };
        Assert.Equal("io", FailureClass.Stamp(node, failed).ErrorClass);
    }

    [Fact]
    public async Task Dispatcher_stamps_every_failed_node_and_no_other()
    {
        var ok = Node(NodeKind.Pipeline, "ok", "aaaaaaaaaaaaaaaa");
        var boom = Node(NodeKind.Pipeline, "boom", "bbbbbbbbbbbbbbbb");
        var executor = new ScriptedExecutor(n => n.Name == "boom"
            ? throw Duck("Conversion Error: bad")
            : new NodeResult(n.Id, n.Kind, n.Name, NodeStatus.Success, 1, TimeSpan.Zero, null));
        var ctx = new RunContext(null!, new ConnectorRegistry(), new RunPaths(Path.GetTempPath(), "t"),
            NullRunEvents.Instance);

        var result = await new RunOrchestrator(executor, ctx)
            .ExecuteAsync(new CompiledDag([ok, boom]), new RunOptions(), default);

        var failed = result.Nodes.Single(n => n.Name == "boom");
        Assert.Equal("duckdb:conversion", failed.ErrorClass);
        Assert.Equal(FailureClass.Fingerprint(PzErrorCode.NodeFailed, "duckdb:conversion", NodeKind.Pipeline, null),
            failed.ErrorFingerprint);
        var succeeded = result.Nodes.Single(n => n.Name == "ok");
        Assert.Null(succeeded.ErrorClass);
        Assert.Null(succeeded.ErrorFingerprint);
    }

    [Fact]
    public void Run_results_json_round_trips_class_and_fingerprint_and_omits_them_for_success()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-tests", Guid.NewGuid().ToString("N"));
        try
        {
            var paths = new RunPaths(dir, "test-run");
            var node = Node(NodeKind.Pipeline, "p", "cccccccccccccccc");
            var failed = FailureClass.Stamp(node,
                Failed(node, new PzError("PZ0501", "boom", null, null, null)) with { ErrorClass = "io" });
            var ok = new NodeResult(new NodeId("dddddddddddddddd"), NodeKind.Pipeline, "q", NodeStatus.Success, 1,
                TimeSpan.Zero, null);

            new RunResultsWriter(paths, "2026-07-02T10:15:00.123Z").WriteSnapshot([failed, ok], "completed_with_failures");

            var text = File.ReadAllText(paths.RunResultsPath);
            var compact = text.ReplaceLineEndings("").Replace(" ", "");
            // The structured diagnostic follows the fingerprint (additive).
            Assert.Contains($"\"error\":{{\"code\":\"PZ0501\",\"message\":\"boom\",\"class\":\"io\",\"fingerprint\":\"{failed.ErrorFingerprint}\",\"diagnostic\":{{\"code\":\"PZ0501\",\"message\":\"boom\"",
                compact, StringComparison.Ordinal);
            Assert.Contains("\"error\":null", compact, StringComparison.Ordinal);

            var prior = RunResultsReader.ReadLatest(dir)!;
            var priorError = prior.Nodes.Single(n => n.Name == "p").Error!;
            Assert.Equal("io", priorError.Class);
            Assert.Equal(failed.ErrorFingerprint, priorError.Fingerprint);
            Assert.Null(prior.Nodes.Single(n => n.Name == "q").Error);
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort */ }
        }
    }

    /// <summary>DuckDB.NET exposes no public constructor, so the exception is built the way the driver builds it.</summary>
    private static DuckDBException Duck(string message, DuckDBErrorType type = DuckDBErrorType.Invalid)
    {
        const System.Reflection.BindingFlags all = System.Reflection.BindingFlags.Instance |
            System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic;
        foreach (var ctor in typeof(DuckDBException).GetConstructors(all))
        {
            var ps = ctor.GetParameters();
            if (ps.Length == 2 && ps[0].ParameterType == typeof(string) && ps[1].ParameterType == typeof(DuckDBErrorType))
            {
                return (DuckDBException)ctor.Invoke([message, type]);
            }

            if (ps.Length == 2 && ps[0].ParameterType == typeof(DuckDBErrorType) && ps[1].ParameterType == typeof(string))
            {
                return (DuckDBException)ctor.Invoke([type, message]);
            }
        }

        throw new InvalidOperationException("DuckDBException has no (string, DuckDBErrorType) constructor: " +
            string.Join("; ", typeof(DuckDBException).GetConstructors(all).Select(c => c.ToString())));
    }

    private static DagNode Node(NodeKind kind, string name = "n", string id = "0000000000000001") =>
        new(new NodeId(id), kind, name, [], null, name);

    private static NodeResult Failed(DagNode node, PzError error) => NodeResult.Failed(node, error);

    private sealed class ScriptedExecutor(Func<DagNode, NodeResult> run) : INodeExecutor
    {
        public Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct) =>
            Task.FromResult(run(node));
    }
}
