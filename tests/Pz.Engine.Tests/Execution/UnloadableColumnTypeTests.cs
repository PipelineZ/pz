using System.Diagnostics.CodeAnalysis;
using Apache.Arrow;
using Apache.Arrow.Types;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Tests.Execution;

/// <summary>A connector that returns Arrow types pz cannot land fails the read naming every such column and its type,
/// in the message a run records and in its structured diagnostic, with a next step.</summary>
public sealed class UnloadableColumnTypeTests : IAsyncLifetime
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-tests", Guid.NewGuid().ToString("N"));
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

    [Fact]
    public async Task Every_unloadable_column_is_named_with_its_type_and_nothing_is_masked()
    {
        var schema = new Schema(
        [
            new Field("id", Int64Type.Default, nullable: false),
            new Field("small", Int8Type.Default, nullable: true),
            new Field("at", new TimestampType(TimeUnit.Nanosecond, "UTC"), nullable: true),
            new Field("tags", new ListType(new Field("item", FloatType.Default, nullable: true)), nullable: true),
        ], null);
        var registry = new ConnectorRegistry();
        registry.AddSource("streamstub", new StreamingStubConnector(new SchemaOnlySource(schema), ConnectorCapabilities.None));
        var ctx = new RunContext(_duck, registry, new RunPaths(_dir, "test-run"), NullRunEvents.Instance);
        var connection = new ConnectionDef("mem", "streamstub", new Dictionary<string, object?>(),
            [new DatasetDef("numbers", new Dictionary<string, object?>(), null)], "sources/mem.yml");
        var node = new DagNode(new NodeId("aaaaaaaaaaaaaaaa"), NodeKind.SourceLoad, "src_mem__numbers",
            [], null, new SourceDatasetDef(connection, connection.Datasets[0]));

        var result = await new KindDispatchingExecutor().ExecuteAsync(node, ctx, default);

        Assert.Equal(NodeStatus.Failed, result.Status);
        Assert.Equal("PZ0501", result.Error!.Code);
        const string Named = "pz cannot load column(s) 'small' (int8), 'at' (timestamp[ns]), 'tags' (list<float>);";
        Assert.StartsWith(Named, result.Error.Message, StringComparison.Ordinal);
        Assert.Contains("\n\npz: cast these columns at the source", result.Error.Message, StringComparison.Ordinal);
        Assert.StartsWith(Named, result.Diagnostic!.Message, StringComparison.Ordinal);
        Assert.StartsWith("cast these columns at the source", result.Diagnostic.Hint, StringComparison.Ordinal);
    }

    private sealed class SchemaOnlySource(Schema schema) : ISource
    {
        public ValueTask<DatasetSchema> GetSchemaAsync(DatasetSpec spec, CancellationToken ct) => new(new DatasetSchema(schema));

        public bool TryGetNativeScan(DatasetSpec spec, [NotNullWhen(true)] out NativeScan? scan)
        {
            scan = null;
            return false;
        }

        public ValueTask<IReadOnlyList<IDatasetPartition>> PlanReadAsync(DatasetSpec spec, ReadHints hints, CancellationToken ct) =>
            new((IReadOnlyList<IDatasetPartition>)[]);

        public ValueTask DisposeAsync() => default;
    }
}
