using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Preview;

namespace Pz.Engine.Tests.Preview;

/// <summary>A canonical name is an alias for display and lookup only: a policy <c>hide_columns</c> rule holds whichever
/// name the caller typed, for runs indexed with labels and for runs written before labels existed.</summary>
public sealed class PreviewByLabelPolicyTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "pz-preview-label-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private async Task<string> RunDir(bool labelled)
    {
        var dir = Path.Combine(_root, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        await using var duck = DuckSession.Open(Path.Combine(dir, "staging.duckdb"));
        await duck.ExecuteAsync("create schema staging");
        await duck.ExecuteAsync(
            "create table staging.src_crm__customers as select range as id, 'user' || range || '@x.test' as email from range(5)");
        var connection = new ConnectionDef("crm", "localfiles", new Dictionary<string, object?> { ["root"] = "/data" },
            [new DatasetDef("customers", new Dictionary<string, object?> { ["path"] = "c.csv" }, null)], "connections.yml");
        var node = new DagNode(new NodeId("1".PadLeft(16, '0')), NodeKind.SourceLoad, "src_crm__customers", [], null,
            new SourceDatasetDef(connection, connection.Datasets[0]))
        {
            Label = labelled ? "crm.customers" : null,
        };
        await PreviewIndex.WriteAsync(duck, new CompiledDag([node]), [], default);
        return dir;
    }

    [Theory]
    [InlineData(true, "crm.customers", "customers.email")]
    [InlineData(true, "crm.customers", "crm.customers.email")]
    [InlineData(true, "crm.customers", "custom*.email")]
    [InlineData(true, "src_crm__customers", "crm.customers.email")]
    [InlineData(false, "crm.customers", "customers.email")]
    [InlineData(false, "crm.customers", "crm.customers.email")]
    [InlineData(false, "crm.customers", "custom*.email")]
    public async Task A_hidden_column_stays_hidden_whatever_name_the_node_is_previewed_by(
        bool labelled, string asked, string rule)
    {
        var result = await PreviewRunReader.ReadAsync(
            await RunDir(labelled), "run-1", asked, 10, default, ActorKind.Human, [rule]);

        Assert.Equal(5, result.TotalRows);
        Assert.DoesNotContain(result.Columns, c => c.Name == "email" && !c.Redacted);
        Assert.DoesNotContain(result.Rows, r => r.Any(cell => cell.Text?.Contains('@', StringComparison.Ordinal) == true));
    }

    [Fact]
    public async Task Staging_queries_list_a_hidden_column_once_under_its_internal_name()
    {
        var dir = await RunDir(labelled: true);
        await using var duck = DuckSession.OpenReadOnly(Path.Combine(dir, "staging.duckdb"));
        var hidden = await PreviewIndex.HiddenColumnsAsync(duck, ["crm.customers.email"], default);
        Assert.Equal(["src_crm__customers.email"], hidden);
    }
}
