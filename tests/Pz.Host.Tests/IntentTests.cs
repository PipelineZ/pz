using System.Text;
using Pz.Contracts;

namespace Pz.Host.Tests;

/// <summary>Intent in the analysed manifest, the pii closure along lineage, and the rule that a project without
/// intent analyses to a manifest with none of its keys.</summary>
public sealed class IntentTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public IntentTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private const string Connections =
        "raw:\n  connector: localfiles\n  root: in\n  description: Vendor drops\n  owner: vendor-team\n  entities:\n" +
        "    orders:\n      description: One row per order\n      owner: sales\n" +
        "      columns:\n        - { name: amount, pii: true, description: What the buyer paid }\n" +
        "      read:\n        path: o.csv\n        format: csv\n        columns:\n          id: bigint\n          cust: varchar\n          amount: double\n" +
        "    custs:\n      read:\n        path: c.csv\n        format: csv\n        columns:\n          cust: varchar\n          name: varchar\n" +
        "lake:\n  connector: localfiles\n  root: out\n";

    private string Project(string connections, params (string Name, string Text)[] files)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), "name: intent\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        foreach (var (name, text) in files)
        {
            File.WriteAllText(Path.Combine(dir, name), text);
        }

        return dir;
    }

    private string Standard(string connections = Connections) => Project(
        connections,
        ("pipelines/joined.sql",
            "select o.id, c.name, o.amount * 2 as twice from {{ source('raw', 'orders') }} o " +
            "join {{ source('raw', 'custs') }} c using (cust)\n"),
        ("pipelines/totals.sql", "select name, sum(twice) as total from {{ ref('joined') }} group by name\n"),
        ("pipelines/report.sql", "select name, total + 1 as padded from {{ ref('totals') }}\n"),
        ("pipelines/configs/joined.yml",
            "pipeline: joined\ndescription: Orders with their customer\nowner: analytics\ncolumns:\n" +
            "  - { name: name, description: Customer name }\n"));

    private static ManifestNode Node(Manifest m, string name) => m.Nodes.Single(n => LineageGraph.DisplayName(n) == name);

    [Fact]
    public async Task The_manifest_carries_descriptions_owners_and_column_notes()
    {
        var result = await new PzHost().AnalyzeAsync(Standard(), new AnalyzeOptions(BindSchemas: true));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        var raw = Assert.Single(manifest.Connections!, c => c.Name == "raw");
        Assert.Equal(("Vendor drops", "vendor-team"), (raw.Description, raw.Owner));
        var orders = Assert.Single(raw.Entities!, e => e.Name == "orders");
        Assert.Equal(("One row per order", "sales"), (orders.Description, orders.Owner));
        Assert.Equal(("What the buyer paid", true, "double"),
            (orders.Columns!.Single(c => c.Name == "amount").Description, orders.Columns!.Single(c => c.Name == "amount").Pii == true,
                orders.Columns!.Single(c => c.Name == "amount").Type));

        var joined = Node(manifest, "joined");
        Assert.Equal(("Orders with their customer", "analytics"), (joined.Description, joined.Owner));
        Assert.Equal("Customer name", joined.OutputSchema!.Single(c => c.Name == "name").Description);
        Assert.Equal(("One row per order", "sales"),
            (Node(manifest, "raw.orders").Description, Node(manifest, "raw.orders").Owner));
        Assert.Null(Node(manifest, "totals").Description);
    }

    [Fact]
    public async Task Pii_follows_the_column_lineage_across_three_hops_and_stays_off_the_others()
    {
        var result = await new PzHost().AnalyzeAsync(Standard(), new AnalyzeOptions(BindSchemas: true));

        var manifest = result.Value!;
        ManifestColumn Of(string node, string column) => Node(manifest, node).OutputSchema!.Single(c => c.Name == column);
        Assert.True(Of("raw.orders", "amount").Pii);
        Assert.Null(Of("raw.orders", "amount").InheritedPii);
        Assert.True(Of("joined", "twice").InheritedPii);
        Assert.True(Of("totals", "total").InheritedPii);
        Assert.True(Of("report", "padded").InheritedPii);
        Assert.Null(Of("joined", "id").InheritedPii);
        Assert.Null(Of("joined", "name").InheritedPii);
        Assert.Null(Of("totals", "name").InheritedPii);
        Assert.Null(Of("report", "name").InheritedPii);
    }

    [Fact]
    public async Task A_documented_column_the_pipeline_does_not_output_warns_with_the_nearest_name()
    {
        var dir = Standard();
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "joined.yml"),
            "pipeline: joined\ncolumns:\n  - { name: nme, description: Customer name }\n");

        var result = await new PzHost().AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));

        Assert.Contains(result.Warnings, w => w.Code == "PZ0404" && w.Message.Contains("did you mean 'name'", StringComparison.Ordinal));
        var warning = result.Warnings.Single(w => w.Code == "PZ0404");
        Assert.NotEmpty(warning.Fixes);
    }

    [Fact]
    public void Intent_changes_no_node_id_and_a_project_without_intent_has_none_of_its_keys()
    {
        var bare = Standard(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n" +
            "    orders:\n      read:\n        path: o.csv\n        format: csv\n        columns:\n          id: bigint\n          cust: varchar\n          amount: double\n" +
            "    custs:\n      read:\n        path: c.csv\n        format: csv\n        columns:\n          cust: varchar\n          name: varchar\n" +
            "lake:\n  connector: localfiles\n  root: out\n");
        File.Delete(Path.Combine(bare, "pipelines", "configs", "joined.yml"));
        var noted = Standard();

        var plain = new PzHost().Analyze(bare).Value!;
        var documented = new PzHost().Analyze(noted).Value!;

        Assert.Equal(plain.Nodes.Select(n => n.Id), documented.Nodes.Select(n => n.Id));
        var text = Encoding.UTF8.GetString(ManifestJson.Write(plain));
        foreach (var key in new[] { "\"description\"", "\"owner\"", "\"pii\"", "\"inheritedPii\"", "\"docs\"" })
        {
            Assert.DoesNotContain(key, text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void No_shipped_template_analyses_to_a_manifest_with_an_intent_key()
    {
        var templates = Path.Combine(RepoRoot(), "templates");
        var checkedAny = 0;
        foreach (var dir in Directory.GetDirectories(templates).OrderBy(d => d, StringComparer.Ordinal))
        {
            var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));
            Assert.True(result.Ok, $"{Path.GetFileName(dir)}: " + string.Join("; ", result.Errors.Select(e => e.Message)));
            var text = Encoding.UTF8.GetString(ManifestJson.Write(result.Value!));
            foreach (var key in new[] { "\"description\"", "\"owner\"", "\"pii\"", "\"inheritedPii\"", "\"docs\"" })
            {
                Assert.DoesNotContain(key, text, StringComparison.Ordinal);
            }

            checkedAny++;
        }

        Assert.True(checkedAny >= 4);
    }

    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
            {
                return dir.FullName;
            }
        }

        throw new InvalidOperationException("repository root not found");
    }

}
