using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Preview;

namespace Pz.Engine.Tests.Preview;

/// <summary>A canonical name is an alias for display and lookup only: a policy <c>hide_columns</c> rule holds whichever
/// name it was written against (internal and folded, canonical and unfolded, a label, a bare-entity glob) and whichever
/// name the node is previewed by, for runs indexed with labels and names and for runs written before either.</summary>
public sealed class PreviewByLabelPolicyTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "pz-preview-label-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best-effort cleanup */ }
    }

    /// <summary>A run that staged one source load, <paramref name="connection"/>.<paramref name="entity"/>. A
    /// <paramref name="labelled"/> run indexes the label and every name; an unlabelled one is written the way a pz
    /// before labels wrote it (internal name only, no names column).</summary>
    private async Task<string> RunDir(string connection, string entity, bool labelled)
    {
        var dir = Path.Combine(_root, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var internalName = StagingName.ForSourceLoad(connection, entity);
        await using var duck = DuckSession.Open(Path.Combine(dir, "staging.duckdb"));
        await duck.ExecuteAsync("create schema staging");
        await duck.ExecuteAsync(
            $"create table staging.\"{internalName}\" as select range as id, 'user' || range || '@x.test' as email from range(5)");
        if (labelled)
        {
            var source = new ConnectionDef(connection, "localfiles", new Dictionary<string, object?> { ["root"] = "/data" },
                [new DatasetDef(entity, new Dictionary<string, object?> { ["path"] = "c.csv" }, null)], "connections.yml");
            var node = new DagNode(new NodeId("1".PadLeft(16, '0')), NodeKind.SourceLoad, internalName, [], null,
                new SourceDatasetDef(source, source.Datasets[0]))
            {
                Label = NodeLabels.ForSource(connection, entity),
            };
            await PreviewIndex.WriteAsync(duck, new CompiledDag([node]), [], default);
        }
        else
        {
            await duck.ExecuteAsync("create schema pz_meta");
            await duck.ExecuteAsync(
                "create table pz_meta.preview_nodes (node varchar, relation varchar, redacted_columns varchar[], pii_columns varchar[])");
            await duck.ExecuteAsync("create table pz_meta.preview_excluded (node varchar, kind varchar)");
            await duck.ExecuteAsync(
                $"insert into pz_meta.preview_nodes values ('{internalName}', 'staging.{internalName}', []::varchar[], []::varchar[])");
        }

        return dir;
    }

    public static TheoryData<string, string, string> Cases()
    {
        var data = new TheoryData<string, string, string>();
        (string Connection, string Entity)[] sources = [("crm", "customers"), ("erp", "dbo.customers"),
            ("files", "in/customers-2024"), ("crm_", "customers")];
        foreach (var (connection, entity) in sources)
        {
            var internalName = StagingName.ForSourceLoad(connection, entity);
            var folded = internalName[(4 + connection.Length + 2)..];
            string[] rules =
            [
                $"{connection}.{entity}.email",
                $"{entity}.email",
                $"{folded}.email",
                $"{internalName}.email",
                $"{connection}.{folded}.email",
                "*customers*.email",
            ];
            foreach (var rule in rules)
            {
                data.Add(connection, entity, rule);
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task A_hidden_column_stays_hidden_by_any_name_in_any_run(string connection, string entity, string rule)
    {
        var internalName = StagingName.ForSourceLoad(connection, entity);
        foreach (var labelled in new[] { true, false })
        {
            var dir = await RunDir(connection, entity, labelled);
            foreach (var asked in new[] { $"{connection}.{entity}", internalName })
            {
                var result = await PreviewRunReader.ReadAsync(dir, "run-1", asked, 10, default, ActorKind.Human, [rule]);

                Assert.Equal(5, result.TotalRows);
                Assert.True(result.Columns.Single(c => c.Name == "email").Redacted,
                    $"email shown: rule '{rule}', previewed as '{asked}', labelled run: {labelled}");
                Assert.DoesNotContain(result.Rows, r => r.Any(cell => cell.Text?.Contains('@', StringComparison.Ordinal) == true));
            }

            await using var duck = DuckSession.OpenReadOnly(Path.Combine(dir, "staging.duckdb"));
            var hidden = await PreviewIndex.HiddenColumnsAsync(duck, [rule], default);
            Assert.Equal([$"{internalName}.email"], hidden);
        }
    }

    [Theory]
    [InlineData("orders.*", "orders_daily", "id", false)]
    [InlineData("orders.*", "orders", "id", true)]
    [InlineData("crm.dbo.orders.email", "src_crm__dbo_orders", "email", true)]
    [InlineData("crm_.orders.email", "src_crm___orders", "email", true)]
    [InlineData("other.orders.email", "src_crm__orders", "email", false)]
    public void Folding_applies_to_the_relation_part_only(string rule, string node, string column, bool hidden) =>
        Assert.Equal(hidden, ColumnHiding.IsHidden([rule], node, column));
}
