using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.Resilience;
using Pz.Engine.State;

namespace Pz.Engine.Tests.Artifacts;

/// <summary>The engine's hand-written writer is the oracle: whatever it writes, the Contracts reader and writer
/// reproduce byte for byte, and every block it can emit lands in the Contracts shape.</summary>
public sealed class RunResultsContractParityTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private static NodeResult Node(string id, NodeKind kind, string name, NodeStatus status = NodeStatus.Success) =>
        new(new NodeId(id), kind, name, status, 7, TimeSpan.FromMilliseconds(31), null);

    private static IReadOnlyList<NodeResult> EveryBlock()
    {
        var full = Node("aaaaaaaaaaaaaaaa", NodeKind.SourceLoad, "pg.orders") with
        {
            Timings = new NodeTimings(TimeSpan.FromMilliseconds(4), TimeSpan.FromMilliseconds(9)),
            Ops = new OpStats(14, 1, 250),
            Partitions = new PartitionStats(8, 8, 3, 0),
            Delivery = new DeliveryStats("atomic", 0, 0),
            Cdc = new CdcStats(3, 1, 0),
            SyncStateCandidate = new SyncState("0/1A2B3C4", "run"),
            Observed = new ObservedSchema([new SchemaColumn("id", "BIGINT")], "ff00"),
            WatermarkCandidate = new Watermark("updated_at", "Timestamp", "2026-12-17T10:00:00Z", "run"),
            Provenance = NodeProvenance.Reused,
            CaughtUp = true,
            Facts = new NodeFacts("postgres", "pg", NodeFacts.NativeScan,
                new StageTimings(TimeSpan.FromMilliseconds(700), TimeSpan.FromMilliseconds(90), null, null,
                    TimeSpan.Zero, TimeSpan.FromMilliseconds(120)),
                2,
                new Pz.Connectors.Abstractions.RemoteStats(15, 123456, 640, 1, 12.5, "ru", [new("pages", 3), new("half", 0.5)], 0)),
        };
        var failed = Node("bbbbbbbbbbbbbbbb", NodeKind.SinkWrite, "lake.daily", NodeStatus.Failed) with
        {
            Error = new PzError("PZ0501", "write refused", null, null, null),
            ErrorClass = "transient",
            ErrorFingerprint = "9f8e7d",
            Cdc = new CdcStats(0, 0, 0),
        };
        var withheld = Node("eeeeeeeeeeeeeeee", NodeKind.SourceLoad, "pg.people") with
        {
            WatermarkCandidate = new Watermark("born_at", "Timestamp", "1990-01-01T00:00:00Z", "run"),
            WatermarkWithheld = true,
        };
        var check = Node("ffffffffffffffff", NodeKind.Check, "fresh") with
        {
            CheckObserved = new CheckObserved
            {
                Metric = CheckObserved.MetricAgeSeconds, Value = 3600, Unit = CheckObserved.UnitSeconds, Rows = 12,
                Bound = new FactBound { Max = 86400 }, Passed = true, Latest = "2026-12-17T09:00:00.000000Z",
                Masked = true,
            },
        };
        var sink = Node("1111111111111111", NodeKind.SinkWrite, "lake.people") with
        {
            DataAsOf = new DataAsOf
            {
                Column = "born_at", Source = DataAsOf.SourceDeclared, Rows = 12, Nulls = 1, Strategy = "merge",
                Withheld = DataFactsJson.WithheldMarked, Masked = true,
            },
        };
        return
        [
            full, failed, Node("cccccccccccccccc", NodeKind.Pipeline, "daily"),
            Node("dddddddddddddddd", NodeKind.Check, "chk", NodeStatus.Skipped), withheld, check, sink,
        ];
    }

    [Fact]
    public void Contracts_round_trips_what_the_engine_writes_and_maps_every_block()
    {
        var paths = new RunPaths(_dir, "test-run");
        var writer = new RunResultsWriter(paths, "2026-07-02T10:15:00.123Z");
        writer.WriteSnapshot(EveryBlock(), "completed_with_failures",
            new RunPhasesPayload(3, 41, 12, null, 5, 4100, 9),
            [new Pz.DuckDb.LoadedExtension("jev", "58e5484")], "test");

        var bytes = File.ReadAllBytes(paths.RunResultsPath);
        var results = RunResultsJson.Read(bytes);

        Assert.Equal(bytes, RunResultsJson.Write(results));
        Assert.Equal("test-run", results.RunId);
        Assert.Equal("test", results.Command);
        Assert.Equal(4100, results.Phases!.ExecuteMs);
        Assert.Null(results.Phases.RestoreCheckMs);
        Assert.Equal("jev", results.Extensions![0].Name);
        var node = results.Nodes[0];
        Assert.Equal("SourceLoad", node.Kind);
        Assert.Equal("reused", node.Provenance);
        Assert.Equal(9, node.Timings!.ConsumerStallMs);
        Assert.Equal(250, node.Ops!.ThrottleWaitMs);
        Assert.Equal(3, node.Partitions!.Reused);
        Assert.Equal("atomic", node.Delivery!.AbortSemantics);
        Assert.Equal("0/1A2B3C4", node.Cdc!.Position);
        Assert.Equal("BIGINT", node.ObservedSchema!.Columns[0].Type);
        Assert.Equal("updated_at", node.Watermark!.Cursor);
        Assert.True(node.CaughtUp);
        Assert.Equal("native_scan", node.Strategy);
        Assert.Equal(120, node.Stages!.IngestStartMs);
        Assert.Equal(2, node.Attempts);
        Assert.Equal(0.5, node.Remote!.Extras!["half"]);
        Assert.Equal("9f8e7d", results.Nodes[1].Error!.Fingerprint);
        Assert.Null(results.Nodes[1].Cdc!.Position);
        Assert.Equal("skipped", results.Nodes[3].Status);
        Assert.Equal(DataFactsJson.WithheldMarked, results.Nodes[4].Watermark!.Withheld);
        Assert.Null(results.Nodes[4].Watermark!.Value);
        Assert.DoesNotContain("1990-01-01", System.Text.Encoding.UTF8.GetString(bytes), StringComparison.Ordinal);
        Assert.Equal(3600, results.Nodes[5].Observed!.Value);
        Assert.True(results.Nodes[5].Observed!.Masked);
        Assert.Null(results.Nodes[5].Observed!.CountsOnly().Latest);
        Assert.Equal("merge", results.Nodes[6].DataAsOf!.Strategy);
        Assert.Equal(DataFactsJson.WithheldMarked, results.Nodes[6].DataAsOf!.Withheld);
    }

    [Fact]
    public void A_running_snapshot_round_trips_too()
    {
        var paths = new RunPaths(_dir, "test-run");
        new RunResultsWriter(paths, "2026-07-02T10:15:00.123Z").WriteSnapshot(EveryBlock(), "running");

        var bytes = File.ReadAllBytes(paths.RunResultsPath);
        Assert.Equal(bytes, RunResultsJson.Write(RunResultsJson.Read(bytes)));
    }
}
