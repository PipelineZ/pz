using System.Text;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

/// <summary>The documentation catalog: a golden for the shipped sample with intent added, byte-identical on a second
/// run, and the coverage check. <c>PZ_UPDATE_DOCS_GOLDEN=1</c> rewrites the golden files.</summary>
public sealed class DocsTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public DocsTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string DocumentedSample()
    {
        var dir = Path.Combine(_work, "sample");
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), dir);
        var connections = Path.Combine(dir, "connections.yml");
        var text = File.ReadAllText(connections).Replace("\r\n", "\n", StringComparison.Ordinal);
        text = text.Replace("raw:\n  connector: localfiles\n",
            "raw:\n  connector: localfiles\n  description: CSV files the shop exports each night\n  owner: shop-team\n", StringComparison.Ordinal);
        text = text.Replace("    orders:\n      read:\n",
            "    orders:\n      description: One row per order, as the shop booked it\n      owner: sales\n" +
            "      columns:\n        - { name: amount, description: Order value, pii: true }\n        - { name: status, description: Shop-side status }\n" +
            "      read:\n", StringComparison.Ordinal);
        File.WriteAllText(connections, text);
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ndescription: Orders with the columns the marts need\nowner: analytics\n" +
            "columns:\n  - { name: id, description: Order id }\n  - { name: amount, description: Order value }\n");
        File.WriteAllText(Path.Combine(dir, "intro.md"), "Everything the sample project moves, in one place.\n");
        File.WriteAllText(Path.Combine(dir, "project.yml"),
            File.ReadAllText(Path.Combine(dir, "project.yml")).TrimEnd('\n') + "\ndocs:\n  title: Sample catalog\n  intro: intro.md\n");
        return dir;
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.GetFiles(from))
        {
            File.Copy(file, Path.Combine(to, Path.GetFileName(file)), overwrite: true);
        }

        foreach (var dir in Directory.GetDirectories(from))
        {
            CopyTree(dir, Path.Combine(to, Path.GetFileName(dir)));
        }
    }

    private static string GoldenDir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
            {
                return Path.Combine(dir.FullName, "tests", "Pz.Host.Tests", "DocsGolden", "sample");
            }
        }

        throw new InvalidOperationException("repository root not found");
    }

    [Fact]
    public async Task The_catalog_of_the_documented_sample_matches_the_golden_files_byte_for_byte()
    {
        var result = await new PzHost().DocsAsync(DocumentedSample());

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var files = result.Value!.Files;
        var golden = GoldenDir();
        if (Environment.GetEnvironmentVariable("PZ_UPDATE_DOCS_GOLDEN") == "1")
        {
            if (Directory.Exists(golden))
            {
                Directory.Delete(golden, recursive: true);
            }

            foreach (var file in files)
            {
                var path = Path.Combine(golden, file.Path);
                Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                File.WriteAllBytes(path, new UTF8Encoding(false).GetBytes(file.Content));
            }
        }

        var expected = Directory.GetFiles(golden, "*", SearchOption.AllDirectories)
            .Select(f => Path.GetRelativePath(golden, f).Replace('\\', '/')).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(expected, files.Select(f => f.Path).Order(StringComparer.Ordinal).ToList());
        foreach (var file in files)
        {
            Assert.Equal(File.ReadAllText(Path.Combine(golden, file.Path)), file.Content);
        }

        Assert.All(files, f =>
        {
            Assert.DoesNotContain('\r', f.Content);
            Assert.EndsWith("\n", f.Content, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task A_second_run_over_the_same_project_gives_the_same_bytes()
    {
        var dir = DocumentedSample();

        var first = (await new PzHost().DocsAsync(dir)).Value!;
        var second = (await new PzHost().DocsAsync(dir)).Value!;

        Assert.Equal(first.Files.Select(f => (f.Path, f.Content)), second.Files.Select(f => (f.Path, f.Content)));
    }

    [Fact]
    public async Task Missing_text_renders_as_undocumented_and_pii_is_flagged()
    {
        var result = await new PzHost().DocsAsync(DocumentedSample());

        var files = result.Value!.Files.ToDictionary(f => f.Path, f => f.Content);
        Assert.Contains("_undocumented_", files["nodes/order_totals.md"], StringComparison.Ordinal);
        Assert.Contains("| amount | DOUBLE | Order value | yes |", files["nodes/raw.orders.md"], StringComparison.Ordinal);
        Assert.Contains("```mermaid", files["lineage.md"], StringComparison.Ordinal);
        Assert.StartsWith("# Sample catalog\n\nEverything the sample project moves", files["index.md"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task Coverage_counts_documented_nodes_and_columns_and_the_check_reports_the_gap()
    {
        var catalog = (await new PzHost().DocsAsync(DocumentedSample())).Value!;
        var coverage = catalog.Coverage;

        Assert.True(coverage.Nodes > coverage.NodesDocumented);
        Assert.True(coverage.NodesDocumented >= 2);
        Assert.True(coverage.Columns > coverage.ColumnsDocumented);
        Assert.Contains(coverage.Undocumented, u => u.StartsWith("node ", StringComparison.Ordinal));

        var pz = new PzHost();
        Assert.Null(pz.CheckDocsCoverage(coverage, 0));
        var under = pz.CheckDocsCoverage(coverage, 100)!;
        Assert.Equal(PzErrorCode.DocsCoverageBelowMinimum, under.Code);
        Assert.Contains("Undocumented:", under.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_project_that_does_not_load_returns_its_errors_and_no_catalog()
    {
        var dir = Path.Combine(_work, "empty");
        Directory.CreateDirectory(dir);

        var result = await new PzHost().DocsAsync(dir);

        Assert.False(result.Ok);
        Assert.Null(result.Value);
    }
}
