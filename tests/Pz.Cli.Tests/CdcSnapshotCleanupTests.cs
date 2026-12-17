using Pz.Host;
using System.Diagnostics.CodeAnalysis;
using Pz.Cli.Commands;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Cli.Tests;

/// <summary>The post-run cleanup drops server-side change-capture state a cdc snapshot created in the run only
/// when that state exists and the store did not end up holding the snapshot's token. A connector that creates no
/// state of its own (SQL Server) is never asked to drop anything, and nothing is announced for it.</summary>
public sealed class CdcSnapshotCleanupTests : IDisposable
{
    private static readonly NodeId Node = new("aaaaaaaaaaaaaaaa");
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-cdc-cleanup-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task An_uncommitted_snapshot_that_left_a_slot_is_dropped_with_a_note()
    {
        var admin = new FakeAdmin(exists: true);
        var notices = new List<string>();

        await Run("postgres", admin, storedToken: null, notices);

        Assert.Equal(1, admin.Drops);
        Assert.Contains("dropped replication slot 'pz_src_orders'", Assert.Single(notices));
    }

    [Fact]
    public async Task A_snapshot_whose_token_the_store_holds_is_kept()
    {
        var admin = new FakeAdmin(exists: true);
        var notices = new List<string>();

        await Run("postgres", admin, storedToken: "snap-token", notices);

        Assert.Equal(0, admin.Drops);
        Assert.Empty(notices);
    }

    [Fact]
    public async Task State_that_is_already_gone_is_left_alone_without_a_note()
    {
        var admin = new FakeAdmin(exists: false);
        var notices = new List<string>();

        await Run("postgres", admin, storedToken: null, notices);

        Assert.Equal(0, admin.Drops);
        Assert.Empty(notices);
    }

    /// <summary>A SQL Server-shaped candidate: the connector says nothing about existence (its capture is the
    /// database's own), so nothing is dropped or announced.</summary>
    [Fact]
    public async Task State_whose_existence_the_connector_does_not_report_is_left_alone()
    {
        var admin = new FakeAdmin(exists: null);
        var notices = new List<string>();

        await Run("postgres", admin, storedToken: null, notices);

        Assert.Equal(0, admin.Drops);
        Assert.Empty(notices);
    }

    [Fact]
    public async Task A_sql_server_dataset_is_never_cleaned_up()
    {
        var admin = new FakeAdmin(exists: true);
        var notices = new List<string>();

        await Run("sqlserver", admin, storedToken: null, notices);

        Assert.Equal(0, admin.Opens);
        Assert.Equal(0, admin.Drops);
        Assert.Empty(notices);
    }

    private async Task Run(string connectorName, FakeAdmin admin, string? storedToken, List<string> notices)
    {
        var dataset = new DatasetDef("orders", new Dictionary<string, object?>(), null,
            new SyncModeDef(SyncMode.Cdc, null, null));
        var source = new ConnectionDef("src", connectorName, new Dictionary<string, object?>(), [dataset],
            "connections.yml");
        var dag = new CompiledDag([
            new DagNode(Node, NodeKind.SourceLoad, "src_src__orders", [], null, new SourceDatasetDef(source, dataset)),
        ]);
        var store = SyncStateStore.Local(_dir);
        if (storedToken is not null)
        {
            store.Set(SyncStateStore.Key("src", "orders"), new SyncState(storedToken, "run-1"));
        }

        var registry = new ConnectorRegistry();
        registry.AddSource(connectorName, new FakeConnector(admin));
        await CdcSnapshotCleanup.DropUncommittedAsync(dag, new Dictionary<NodeId, string> { [Node] = "snap-token" },
            store, registry, notices.Add);
    }

    private sealed class FakeAdmin(bool? exists) : ISource, IChangeCaptureAdmin
    {
        public int Opens { get; set; }
        public int Drops { get; private set; }

        public ValueTask<ChangeCaptureStatus> GetChangeCaptureStatusAsync(DatasetSpec spec, CancellationToken ct) =>
            new(new ChangeCaptureStatus(exists == true, "pz_src_orders", null, []) { Exists = exists });

        public ValueTask DropChangeCaptureStateAsync(DatasetSpec spec, CancellationToken ct)
        {
            Drops++;
            return default;
        }

        public ValueTask<DatasetSchema> GetSchemaAsync(DatasetSpec spec, CancellationToken ct) =>
            throw new NotSupportedException();

        public bool TryGetNativeScan(DatasetSpec spec, [NotNullWhen(true)] out NativeScan? scan)
        {
            scan = null;
            return false;
        }

        public ValueTask<IReadOnlyList<IDatasetPartition>> PlanReadAsync(DatasetSpec spec, ReadHints hints,
            CancellationToken ct) => throw new NotSupportedException();

        public ValueTask DisposeAsync() => default;
    }

    private sealed class FakeConnector(FakeAdmin admin) : ISourceConnector
    {
        public ConnectorInfo Info => new("fake", "0.1.0", ProtocolVersion.Major);
        public ConnectorCapabilities Capabilities => ConnectorCapabilities.ChangeCapture;
        public string ConnectionConfigSchema => "{}";
        public string DatasetConfigSchema => "{}";

        public ValueTask<ValidationResult> ValidateAsync(ConnectorConfig config, CancellationToken ct) =>
            new(ValidationResult.Success);

        public ValueTask<ConnectionCheck> CheckConnectionAsync(ConnectorConfig config, CancellationToken ct) =>
            new(new ConnectionCheck(true));

        public ValueTask<ISource> OpenAsync(ConnectorConfig config, CancellationToken ct)
        {
            admin.Opens++;
            return new(admin);
        }
    }
}
