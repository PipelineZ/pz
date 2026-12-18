using System.Text;

namespace Pz.Contracts.Tests;

public sealed class IntentTests
{
    private static LineageInput In(string node, string column) => new() { Node = node, Relation = node, Column = column };

    private static ManifestColumn Col(string name, bool pii = false) =>
        new() { Name = name, Type = "VARCHAR", Pii = pii ? true : null };

    // src(email pii, id) -> a(mail = email, id) -> b(m = upper(mail), n = id) -> c(k = m || 'x')
    private static Manifest Chain() => new()
    {
        Project = "p",
        Nodes =
        [
            new ManifestNode { Id = "s", Kind = "source_load", Name = "src", OutputSchema = [Col("email", pii: true), Col("id")] },
            Pipeline("a", [("mail", "s", "email"), ("id", "s", "id")]),
            Pipeline("b", [("m", "a", "mail"), ("n", "a", "id")]),
            Pipeline("c", [("k", "b", "m")]),
        ],
    };

    private static ManifestNode Pipeline(string id, (string Name, string Node, string Column)[] columns) => new()
    {
        Id = id,
        Kind = "pipeline",
        Name = id,
        OutputSchema = [.. columns.Select(c => Col(c.Name))],
        Lineage = new NodeLineage
        {
            Columns = [.. columns.Select((c, i) => new LineageColumn
            {
                Name = c.Name, Ordinal = i, Class = "derived", Inputs = [In(c.Node, c.Column)],
            })],
        },
    };

    private static bool? Inherited(Manifest m, string node, string column) =>
        m.Nodes.Single(n => n.Id == node).OutputSchema!.Single(c => c.Name == column).InheritedPii;

    [Fact]
    public void Pii_closure_marks_what_derives_from_a_pii_column_three_hops_down_and_nothing_else()
    {
        var closed = LineageGraph.PiiClosure(Chain());

        Assert.True(Inherited(closed, "a", "mail"));
        Assert.True(Inherited(closed, "b", "m"));
        Assert.True(Inherited(closed, "c", "k"));
        Assert.Null(Inherited(closed, "a", "id"));
        Assert.Null(Inherited(closed, "b", "n"));
        Assert.Null(Inherited(closed, "s", "email"));
    }

    [Fact]
    public void Pii_closure_does_not_mark_a_column_that_is_marked_itself_and_leaves_a_manifest_without_pii_alone()
    {
        var manifest = Chain();
        var marked = manifest with
        {
            Nodes = [.. manifest.Nodes.Select(n => n.Id == "a"
                ? n with { OutputSchema = [Col("mail", pii: true), Col("id")] }
                : n)],
        };

        Assert.Null(Inherited(LineageGraph.PiiClosure(marked), "a", "mail"));
        var without = manifest with
        {
            Nodes = [.. manifest.Nodes.Select(n => n.Id == "s" ? n with { OutputSchema = [Col("email"), Col("id")] } : n)],
        };
        Assert.Same(without, LineageGraph.PiiClosure(without));
    }

    [Fact]
    public void An_intent_manifest_validates_against_the_schema_and_round_trips_byte_for_byte()
    {
        var manifest = LineageGraph.PiiClosure(Chain()) with
        {
            Docs = new ManifestDocs { Title = "Orders", Intro = "docs/intro.md" },
            Connections =
            [
                new ManifestConnection
                {
                    Name = "raw", Connector = "localfiles", Description = "Vendor drops", Owner = "vendor-team",
                    Entities =
                    [
                        new ManifestEntity
                        {
                            Name = "orders", Description = "One row per order", Owner = "sales",
                            Columns = [new ManifestColumn { Name = "email", Type = "varchar", Description = "Buyer", Pii = true }],
                        },
                    ],
                },
            ],
        };
        manifest = manifest with
        {
            Nodes = [.. manifest.Nodes.Select(n => n.Id == "a" ? n with { Description = "Cleaned", Owner = "analytics" } : n)],
        };

        var text = Encoding.UTF8.GetString(ManifestJson.Write(manifest));

        WireShapeTests.AssertValid("manifest", text);
        var read = ManifestJson.Read(text);
        Assert.Equal(("Cleaned", "analytics"), (read.Nodes[1].Description, read.Nodes[1].Owner));
        Assert.True(read.Nodes[2].OutputSchema![0].InheritedPii);
        Assert.Equal("Orders", read.Docs!.Title);
        Assert.Equal(text, Encoding.UTF8.GetString(ManifestJson.Write(read)));
    }

    [Fact]
    public void A_manifest_without_intent_writes_none_of_its_keys()
    {
        var text = Encoding.UTF8.GetString(ManifestJson.Write(new Manifest
        {
            Project = "p",
            Nodes = [new ManifestNode { Id = "n", Kind = "pipeline", Name = "n", OutputSchema = [new ManifestColumn { Name = "a", Type = "BIGINT" }] }],
        }));

        foreach (var key in new[] { "description", "owner", "pii", "inheritedPii", "docs" })
        {
            Assert.DoesNotContain($"\"{key}\"", text, StringComparison.Ordinal);
        }
    }
}
