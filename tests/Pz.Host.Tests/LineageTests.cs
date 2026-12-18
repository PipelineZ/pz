using System.Text;
using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

public sealed class LineageTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public LineageTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private const string Connections =
        "raw:\n  connector: localfiles\n  root: in\n  entities:\n" +
        "    orders:\n      read:\n        path: o.csv\n        format: csv\n        columns:\n          id: bigint\n          cust: varchar\n          amount: double\n          status: varchar\n" +
        "    custs:\n      read:\n        path: c.csv\n        format: csv\n        columns:\n          cust: varchar\n          name: varchar\n" +
        "    mystery:\n      read:\n        path: m.csv\n        format: csv\n" +
        "lake:\n  connector: localfiles\n  root: out\n";

    private string Project(string connections, params (string Name, string Sql)[] pipelines)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), "name: lineage\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        foreach (var (name, sql) in pipelines)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", name), sql);
        }

        return dir;
    }

    private string Standard() => Project(
        Connections,
        ("joined.sql",
            "select o.id, c.name, o.amount * 2 as twice from {{ source('raw', 'orders') }} o " +
            "join {{ source('raw', 'custs') }} c using (cust) where o.status = 'ok'\n"),
        ("totals.sql", "select name, sum(twice) as total from {{ ref('joined') }} group by name\n"),
        ("out.sql", "INSERT INTO {{ sink('lake', 'totals', format: 'csv') }}\nselect * from {{ ref('totals') }}\n"),
        ("blind.sql", "select * from {{ source('raw', 'mystery') }}\n"));

    private static ManifestNode Node(Manifest m, string name) => m.Nodes.Single(n => LineageGraph.DisplayName(n) == name);

    [Fact]
    public async Task Bound_analysis_fills_lineage_on_pipelines_and_sinks_and_leaves_sources_without()
    {
        var result = await new PzHost().AnalyzeAsync(Standard(), new AnalyzeOptions(BindSchemas: true));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        var joined = Node(manifest, "joined").Lineage!;
        Assert.Equal(["id", "name", "twice"], joined.Columns.Select(c => c.Name));
        Assert.Equal(["direct", "direct", "derived"], joined.Columns.Select(c => c.Class));
        Assert.Equal(["id"], joined.Columns[0].Inputs.Select(i => i.Column));
        Assert.Equal(["name"], joined.Columns[1].Inputs.Select(i => i.Column));
        Assert.Equal(["amount"], joined.Columns[2].Inputs.Select(i => i.Column));
        Assert.All(joined.Columns, c => Assert.NotNull(Assert.Single(c.Inputs).Node));
        Assert.Equal("status", Assert.Single(joined.FilterOnly).Column);
        Assert.Contains(joined.JoinKeys, k => k.Column == "cust");

        var totals = Node(manifest, "totals").Lineage!;
        Assert.Equal("aggregated", totals.Columns.Single(c => c.Name == "total").Class);
        Assert.Equal(Node(manifest, "joined").Id, totals.Columns.Single(c => c.Name == "total").Inputs.Single().Node);

        var sink = Node(manifest, "lake.totals").Lineage!;
        Assert.Equal(["name", "total"], sink.Columns.Select(c => c.Name));
        Assert.All(sink.Columns, c => Assert.Equal("direct", c.Class));

        Assert.Null(Node(manifest, "raw.orders").Lineage);
    }

    [Fact]
    public async Task Lineage_column_names_and_order_equal_the_bound_output_schema()
    {
        var result = await new PzHost().AnalyzeAsync(Standard(), new AnalyzeOptions(BindSchemas: true));
        var manifest = result.Value!;

        foreach (var node in manifest.Nodes.Where(n => n.Lineage is not null && n.OutputSchema is not null))
        {
            Assert.Equal(node.OutputSchema!.Select(c => c.Name), node.Lineage!.Columns.Select(c => c.Name));
        }

        Assert.Contains(manifest.Nodes, n => n.Lineage is not null && n.OutputSchema is not null);
    }

    [Fact]
    public async Task A_star_over_an_unbound_source_is_opaque_with_a_notice_and_a_star_over_a_bound_one_expands()
    {
        var result = await new PzHost().AnalyzeAsync(Standard(), new AnalyzeOptions(BindSchemas: true));
        var manifest = result.Value!;

        var blind = Node(manifest, "blind").Lineage!;
        var star = Assert.Single(blind.Columns);
        Assert.Equal(("*", "opaque", "unbound_star"), (star.Name, star.Class, star.OpaqueReason));
        Assert.Contains(manifest.Notices!, n => n.Contains("pipeline 'blind': select * over", StringComparison.Ordinal)
            && n.Contains("columns:", StringComparison.Ordinal));

        Assert.Equal(["name", "total"], Node(manifest, "totals").Lineage!.Columns.Select(c => c.Name));
    }

    [Fact]
    public async Task Without_bound_schemas_there_is_no_lineage_and_the_manifest_bytes_are_unchanged()
    {
        var dir = Standard();
        var host = new PzHost();

        var plain = await host.AnalyzeAsync(dir);
        var bound = await host.AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));

        Assert.All(plain.Value!.Nodes, n => Assert.Null(n.Lineage));
        Assert.DoesNotContain("\"lineage\":", Encoding.UTF8.GetString(ManifestJson.Write(plain.Value!)), StringComparison.Ordinal);
        Assert.Contains("\"lineage\"", Encoding.UTF8.GetString(ManifestJson.Write(bound.Value!)), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_contractless_source_is_expanded_from_the_latest_runs_observed_schema()
    {
        var dir = Standard();
        var runDir = Path.Combine(dir, ".pz", "runs", "20260101T000000Z");
        Directory.CreateDirectory(runDir);
        var first = await new PzHost().AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));
        var source = first.Value!.Nodes.Single(n => n.Entity == "mystery" && n.Direction == "read");
        File.WriteAllText(Path.Combine(runDir, "run_results.json"),
            "{\"version\":1,\"runId\":\"20260101T000000Z\",\"status\":\"success\",\"startedAt\":\"2026-01-01T00:00:00.000Z\"," +
            $"\"nodes\":[{{\"id\":\"{source.Id}\",\"kind\":\"SourceLoad\",\"name\":\"{source.Name}\",\"status\":\"success\"," +
            "\"rows\":1,\"durationMs\":1,\"error\":null,\"observed_schema\":{\"columns\":[{\"name\":\"a\",\"type\":\"BIGINT\"},{\"name\":\"b\",\"type\":\"VARCHAR\"}],\"hintsHash\":\"h\"}}]}");

        var second = await new PzHost().AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));

        var blind = Node(second.Value!, "blind").Lineage!;
        Assert.Equal(["a", "b"], blind.Columns.Select(c => c.Name));
        Assert.All(blind.Columns, c => Assert.Equal("direct", c.Class));
    }

    [Fact]
    public async Task LineageAsync_walks_a_column_both_ways_and_resolves_sources_by_connection_entity()
    {
        var host = new PzHost();
        var dir = Standard();

        var column = await host.LineageAsync(dir, new LineageQuery("totals.total"));
        Assert.True(column.Ok, string.Join("; ", column.Errors.Select(e => e.Message)));
        Assert.Equal("both", column.Value!.Slice.Direction);
        Assert.Contains(column.Value.Slice.Edges, e => e.FromColumn == "twice" && e.ToColumn == "total");
        Assert.Contains(column.Value.Slice.Edges, e => e.FromColumn == "total" && e.ToColumn == "total" && e.Depth == 2
            && column.Value.Manifest.Nodes.Single(n => n.Id == e.ToNode).Kind == "sink_write");
        Assert.Contains(column.Value.Slice.Edges, e => e.FromColumn == "amount" && e.Depth == 2);

        var source = await host.LineageAsync(dir, new LineageQuery("raw.orders.status", LineageDirection.Downstream));
        Assert.True(source.Ok);
        Assert.Contains(source.Value!.Slice.Edges, e => e.Role == "filter" && e.FromColumn == "status");

        var shallow = await host.LineageAsync(dir, new LineageQuery("lake.totals", Depth: 1));
        Assert.All(shallow.Value!.Slice.Edges, e => Assert.Equal(1, e.Depth));
    }

    [Fact]
    public async Task LineageAsync_names_the_near_miss_for_an_unknown_node_column_and_rejects_a_bad_depth()
    {
        var host = new PzHost();
        var dir = Standard();

        var node = await host.LineageAsync(dir, new LineageQuery("totls"));
        var nodeError = Assert.Single(node.Errors);
        Assert.Equal(PzErrorCode.LineageNodeUnknown, nodeError.Code);
        Assert.Contains("totals", nodeError.Hint ?? "", StringComparison.Ordinal);

        var column = await host.LineageAsync(dir, new LineageQuery("totals.totl"));
        var columnError = Assert.Single(column.Errors);
        Assert.Equal(PzErrorCode.LineageColumnUnknown, columnError.Code);
        Assert.Contains("total", columnError.Hint ?? "", StringComparison.Ordinal);
        Assert.Contains("name, total", columnError.Message, StringComparison.Ordinal);

        var depth = await host.LineageAsync(dir, new LineageQuery("totals", Depth: 0));
        Assert.Equal(PzErrorCode.LineageArgumentInvalid, Assert.Single(depth.Errors).Code);
    }

    [Fact]
    public async Task A_project_that_does_not_load_returns_its_errors_without_lineage()
    {
        var result = await new PzHost().LineageAsync(Path.Combine(_work, "nothing"), new LineageQuery("x"));

        Assert.False(result.Ok);
        Assert.Null(result.Value);
    }
}
