using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using static Pz.Core.Tests.TestProjects;

namespace Pz.Core.Tests.Dag;

public class NodeLabelsTests
{
    private static CheckDef Check(string type, string[] columns, Dictionary<string, object?>? options = null) =>
        new(type, columns, options ?? []);

    private static CompiledDag Dag()
    {
        var p = Project(
            [Pipe("stg", "select * from {{ source('crm', 'orders') }}",
                checks:
                [
                    Check("not_null", ["id", "email"]),
                    Check("row_count", [], new() { ["min"] = 1L }),
                    Check("row_count", [], new() { ["max"] = 9L }),
                    Check("custom_sql", [], new() { ["name"] = "no_negative", ["sql"] = "select 1 where false" }),
                ]),
             Pipe("mart", Into("out") + "select * from {{ ref('stg') }}")],
            sources: [Crm("orders")],
            sinks: [Sink()]);
        return DagCompiler.Compile(p, Ctx(p));
    }

    private static string LabelOf(CompiledDag dag, string name) => dag.Nodes.Single(n => n.Name == name).DisplayName;

    [Fact]
    public void Every_node_is_labelled_the_way_the_author_wrote_it()
    {
        var dag = Dag();
        Assert.Equal("crm.orders", LabelOf(dag, "src_crm__orders"));
        Assert.Equal("stg", LabelOf(dag, "stg"));
        Assert.Equal("lake.out", LabelOf(dag, "lake.out"));
        Assert.Equal("stg:not_null(id,email)", LabelOf(dag, "check_stg_not_null_id_email"));
        Assert.Equal("stg:no_negative", LabelOf(dag, "check_stg_no_negative"));
        var rowCounts = dag.Nodes.Where(n => n.Kind == NodeKind.Check && n.Name.StartsWith("check_stg_row_count", StringComparison.Ordinal))
            .Select(n => n.DisplayName).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(["stg:row_count", "stg:row_count#2"], rowCounts);
    }

    [Fact]
    public void Labels_are_unique_in_a_dag() =>
        Assert.Equal(Dag().Nodes.Count, Dag().Nodes.Select(n => n.DisplayName).Distinct(StringComparer.Ordinal).Count());

    [Theory]
    [InlineData("crm.orders", "src_crm__orders")]
    [InlineData("src_crm__orders", "src_crm__orders")]
    [InlineData("stg:not_null(id,email)", "check_stg_not_null_id_email")]
    [InlineData("check_stg_not_null_id_email", "check_stg_not_null_id_email")]
    [InlineData("lake.out", "lake.out")]
    public void Find_accepts_the_label_and_the_name(string asked, string expectedName) =>
        Assert.Equal(expectedName, NodeLabels.Find(Dag().Nodes, asked)?.Name);

    [Fact]
    public void Find_returns_null_for_an_unknown_name() =>
        Assert.Null(NodeLabels.Find(Dag().Nodes, "crm.nothing"));

    [Theory]
    [InlineData("crm.orders", "src_crm__orders")]
    [InlineData("stg:not_null(id,email)", "check_stg_not_null_id_email")]
    [InlineData("+stg:not_null(id,email)", "src_crm__orders check_stg_not_null_id_email stg")]
    [InlineData("crm.orders+,stg", "stg")]
    [InlineData("stg:not_null(id,email) crm.orders", "src_crm__orders check_stg_not_null_id_email")]
    public void Selector_accepts_labels_with_commas_inside_parentheses(string expression, string expected)
    {
        var dag = Dag();
        var names = Selector.Apply(dag, expression).Select(id => dag.Nodes.Single(n => n.Id == id).Name)
            .Order(StringComparer.Ordinal).ToList();
        Assert.Equal(expected.Split(' ').Order(StringComparer.Ordinal).ToList(), names);
    }

    [Fact]
    public void A_wildcard_matches_internal_names_only_so_existing_selections_are_unchanged()
    {
        var dag = Dag();
        var names = Selector.Apply(dag, "st*").Select(id => dag.Nodes.Single(n => n.Id == id).Name).ToList();
        Assert.Equal(["stg"], names);
    }

    [Fact]
    public void An_unknown_label_is_PZ0210()
    {
        var ex = Assert.Throws<PzValidationException>(() => Selector.Apply(Dag(), "stg:unique(id)"));
        Assert.Equal(PzErrorCode.SelectorNoMatch, Assert.Single(ex.Errors).Code);
    }

    [Fact]
    public void FindRecorded_maps_a_connection_entity_name_onto_a_run_written_before_labels()
    {
        (string Name, string? Label)[] nodes = [("src_crm__orders", null), ("stg", null)];
        Assert.Equal("src_crm__orders", NodeLabels.FindRecorded(nodes.Select(n => new Rec(n.Name, n.Label)), "crm.orders",
            r => r.Name, r => r.Label)?.Name);
        Assert.Null(NodeLabels.FindRecorded(nodes.Select(n => new Rec(n.Name, n.Label)), "crm.customers",
            r => r.Name, r => r.Label));
    }

    private sealed record Rec(string Name, string? Label);
}
