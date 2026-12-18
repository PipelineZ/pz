using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class LineageTests
{
    private static LineageInput In(string node, string relation, string column) =>
        new() { Node = node, Relation = relation, Column = column };

    // src(a, b) -> stg(a, c = b + 1) filtered on src.z -> mart(total = sum(c)) -> sink
    private static Manifest Sample() => new()
    {
        Project = "demo",
        Nodes =
        [
            new ManifestNode
            {
                Id = "n1", Kind = "source_load", Name = "src_crm__orders", Connection = "crm", Entity = "orders",
                OutputSchema = [new ManifestColumn { Name = "a", Type = "BIGINT" }, new ManifestColumn { Name = "b", Type = "BIGINT" }],
            },
            new ManifestNode
            {
                Id = "n2", Kind = "pipeline", Name = "stg",
                Lineage = new NodeLineage
                {
                    Columns =
                    [
                        new LineageColumn { Name = "a", Ordinal = 0, Class = "direct", Inputs = [In("n1", "src_crm__orders", "a")] },
                        new LineageColumn { Name = "c", Ordinal = 1, Class = "derived", Inputs = [In("n1", "src_crm__orders", "b")] },
                    ],
                    FilterOnly = [In("n1", "src_crm__orders", "z")],
                },
            },
            new ManifestNode
            {
                Id = "n3", Kind = "pipeline", Name = "mart",
                Lineage = new NodeLineage
                {
                    Columns =
                    [
                        new LineageColumn { Name = "total", Ordinal = 0, Class = "aggregated", Inputs = [In("n2", "stg", "c")] },
                    ],
                    JoinKeys = [In("n2", "stg", "a")],
                },
            },
            new ManifestNode
            {
                Id = "n4", Kind = "sink_write", Name = "sink_x", Connection = "wh", Entity = "mart",
                Lineage = new NodeLineage
                {
                    Columns = [new LineageColumn { Name = "total", Ordinal = 0, Class = "direct", Inputs = [In("n3", "mart", "total")] }],
                },
            },
        ],
    };

    [Fact]
    public void A_manifest_with_lineage_validates_and_round_trips_byte_for_byte()
    {
        var text = Encoding.UTF8.GetString(ManifestJson.Write(Sample()));

        WireShapeTests.AssertValid("manifest", text);
        using var document = JsonDocument.Parse(text);
        var lineage = document.RootElement.GetProperty("nodes")[1].GetProperty("lineage").GetRawText();
        WireShapeTests.AssertValid("lineage", lineage);
        Assert.Equal(text, Encoding.UTF8.GetString(ManifestJson.Write(ManifestJson.Read(text))));
        Assert.Equal("derived", ManifestJson.Read(text).Nodes[1].Lineage!.Columns[1].Class);
    }

    [Fact]
    public void A_manifest_without_lineage_writes_no_lineage_key()
    {
        var text = Encoding.UTF8.GetString(ManifestJson.Write(new Manifest
        {
            Project = "p",
            Nodes = [new ManifestNode { Id = "n", Kind = "pipeline", Name = "x" }],
        }));

        Assert.DoesNotContain("lineage", text, StringComparison.Ordinal);
    }

    [Fact]
    public void Upstream_of_a_column_walks_transitively_and_stops_at_the_depth()
    {
        var manifest = Sample();
        var node = manifest.Nodes[3];

        var all = LineageGraph.Walk(manifest, node, "total", LineageDirection.Upstream);
        Assert.Equal(
            ["n4.total<-n3.total@1", "n3.total<-n2.c@2", "n2.c<-n1.b@3"],
            all.Edges.Select(e => $"{e.ToNode}.{e.ToColumn}<-{e.FromNode}.{e.FromColumn}@{e.Depth}").ToList());

        var one = LineageGraph.Walk(manifest, node, "total", LineageDirection.Upstream, depth: 1);
        Assert.Single(one.Edges);
        Assert.Equal("n3", one.Edges[0].FromNode);
    }

    [Fact]
    public void Node_level_upstream_includes_filter_and_join_edges()
    {
        var manifest = Sample();

        var slice = LineageGraph.Walk(manifest, manifest.Nodes[2], null, LineageDirection.Upstream);

        Assert.Contains(slice.Edges, e => e is { Role: "join", FromColumn: "a", ToColumn: null });
        Assert.Contains(slice.Edges, e => e is { Role: "filter", FromColumn: "z", ToNode: "n2" });
        Assert.Contains(slice.Edges, e => e is { Role: "output", FromColumn: "b", ToColumn: "c", Depth: 2 });
    }

    [Fact]
    public void Downstream_of_a_source_column_finds_the_consumers_and_the_row_shaping_ones()
    {
        var manifest = Sample();

        var b = LineageGraph.Walk(manifest, manifest.Nodes[0], "b", LineageDirection.Downstream);
        Assert.Equal(["n2.c", "n3.total", "n4.total"], b.Edges.Select(e => $"{e.ToNode}.{e.ToColumn}").ToList());
        Assert.Equal([1, 2, 3], b.Edges.Select(e => e.Depth).ToList());

        var z = LineageGraph.Walk(manifest, manifest.Nodes[0], "z", LineageDirection.Downstream);
        var edge = Assert.Single(z.Edges);
        Assert.Equal("filter", edge.Role);
        Assert.Null(edge.ToColumn);
    }

    [Fact]
    public void An_opaque_superset_input_of_star_matches_every_column_downstream()
    {
        var manifest = Sample() with
        {
            Nodes =
            [
                .. Sample().Nodes,
                new ManifestNode
                {
                    Id = "n5", Kind = "pipeline", Name = "wide",
                    Lineage = new NodeLineage
                    {
                        Columns = [new LineageColumn
                        {
                            Name = "*", Ordinal = 0, Class = "opaque", OpaqueReason = "unbound_star",
                            Inputs = [In("n1", "src_crm__orders", "*")],
                        }],
                    },
                },
            ],
        };

        var slice = LineageGraph.Walk(manifest, manifest.Nodes[0], "a", LineageDirection.Downstream, depth: 1);

        Assert.Contains(slice.Edges, e => e is { ToNode: "n5", Class: "opaque", OpaqueReason: "unbound_star" });
    }

    [Fact]
    public void References_resolve_by_id_name_and_connection_entity_with_an_optional_column()
    {
        var manifest = Sample();

        Assert.Equal("n3", LineageGraph.Resolve(manifest, "mart")!.Value.Node.Id);
        var column = LineageGraph.Resolve(manifest, "crm.orders.B")!.Value;
        Assert.Equal(("n1", "b", true), (column.Node.Id, column.Column, column.KnownColumn));
        Assert.Equal("n2", LineageGraph.Resolve(manifest, "n2.a")!.Value.Node.Id);

        var missing = LineageGraph.Resolve(manifest, "stg.nope")!.Value;
        Assert.False(missing.KnownColumn);
        Assert.Equal("nope", missing.Column);
        Assert.Null(LineageGraph.Resolve(manifest, "nothing.at.all"));
    }

    [Fact]
    public void A_name_shared_by_a_source_and_a_sink_prefers_the_pipeline_then_the_source()
    {
        var manifest = Sample() with
        {
            Nodes = [.. Sample().Nodes, new ManifestNode { Id = "n9", Kind = "sink_write", Name = "s", Connection = "crm", Entity = "orders" }],
        };

        Assert.Equal(["n1", "n9"], LineageGraph.FindNodes(manifest, "crm.orders").Select(n => n.Id).ToList());
    }

    [Fact]
    public void A_slice_writes_stable_json_that_validates_against_the_lineage_schema()
    {
        var manifest = Sample();
        var slice = LineageGraph.Walk(manifest, manifest.Nodes[3], "total", LineageDirection.Upstream);

        string Write()
        {
            var buffer = new System.Buffers.ArrayBufferWriter<byte>();
            using (var json = new Utf8JsonWriter(buffer))
            {
                json.WriteStartObject();
                LineageJson.WriteMembers(json, manifest, slice);
                json.WriteEndObject();
            }

            return Encoding.UTF8.GetString(buffer.WrittenSpan);
        }

        var text = Write();
        WireShapeTests.AssertValid("lineage", text);
        Assert.Equal(text, Write());
        Assert.StartsWith("{\"node\":\"n4\",\"name\":\"wh.mart\",\"column\":\"total\",\"direction\":\"upstream\",\"edges\":[{\"fromNode\":\"n3\"", text, StringComparison.Ordinal);
        Assert.Contains("\"nodes\":[{\"id\":\"n1\"", text, StringComparison.Ordinal);
    }
}
