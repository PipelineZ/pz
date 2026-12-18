using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`pz docs`: the files it writes, that a second run changes nothing, and the coverage check's exit codes.
/// Joins "console-and-env-serialized" because it redirects Console.Out/Error.</summary>
[Collection("console-and-env-serialized")]
public sealed class DocsCommandTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-docs-cli", Guid.NewGuid().ToString("N"));

    public DocsCommandTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: docs_cli\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      description: Orders\n      read:\n        path: o.csv\n        format: csv\n" +
            "        columns:\n          id: bigint\n          amount: double\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "stg_orders.sql"),
            "select id, amount from {{ source('raw', 'orders') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ndescription: Orders, staged\ncolumns:\n  - { name: id, description: Order id }\n");
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private static (int Exit, string Out, string Err) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        int exit;
        try { exit = CliApp.Build().Parse(args).Invoke(); }
        finally { Console.SetOut(originalOut); Console.SetError(originalErr); }

        return (exit, stdout.ToString().ReplaceLineEndings("\n"), stderr.ToString().ReplaceLineEndings("\n"));
    }

    [Fact]
    public void Docs_writes_the_catalog_to_pz_docs_by_default_and_a_second_run_rewrites_nothing()
    {
        var (exit, _, err) = Run("docs", "--project", _work);

        Assert.True(exit == 0, err);
        var docs = Path.Combine(_work, ".pz", "docs");
        Assert.True(File.Exists(Path.Combine(docs, "index.md")));
        Assert.True(File.Exists(Path.Combine(docs, "lineage.md")));
        Assert.True(File.Exists(Path.Combine(docs, "nodes", "stg_orders.md")));
        Assert.True(File.Exists(Path.Combine(docs, "connections", "raw.md")));
        var stamp = File.GetLastWriteTimeUtc(Path.Combine(docs, "index.md"));
        var before = Directory.GetFiles(docs, "*", SearchOption.AllDirectories)
            .ToDictionary(f => f, File.ReadAllBytes);

        var (again, _, _) = Run("docs", "--project", _work);

        Assert.Equal(0, again);
        Assert.Equal(stamp, File.GetLastWriteTimeUtc(Path.Combine(docs, "index.md")));
        foreach (var (file, bytes) in before)
        {
            Assert.Equal(bytes, File.ReadAllBytes(file));
        }
    }

    [Fact]
    public void Docs_out_writes_there_and_removes_a_page_whose_node_is_gone()
    {
        var target = Path.Combine(_work, "catalog");
        Directory.CreateDirectory(Path.Combine(target, "nodes"));
        File.WriteAllText(Path.Combine(target, "nodes", "gone.md"), "stale\n");

        var (exit, output, _) = Run("docs", "--project", _work, "--out", target);

        Assert.Equal(0, exit);
        Assert.Contains(target, output, StringComparison.Ordinal);
        Assert.True(File.Exists(Path.Combine(target, "nodes", "stg_orders.md")));
        Assert.False(File.Exists(Path.Combine(target, "nodes", "gone.md")));
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "docs")));
    }

    [Fact]
    public void Check_coverage_writes_nothing_and_exits_2_under_the_threshold_and_0_at_or_over_it()
    {
        var (under, output, err) = Run("docs", "--project", _work, "--check-coverage", "--min", "100");
        var (over, _, _) = Run("docs", "--project", _work, "--check-coverage", "--min", "10");

        Assert.Equal(2, under);
        Assert.Contains("nodes:", output, StringComparison.Ordinal);
        Assert.Contains("PZ0152", err, StringComparison.Ordinal);
        Assert.Equal(0, over);
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "docs")));
    }

    [Fact]
    public void A_min_outside_zero_to_one_hundred_is_refused()
    {
        var (exit, _, err) = Run("docs", "--project", _work, "--check-coverage", "--min", "150");

        Assert.Equal(2, exit);
        Assert.Contains("--min", err, StringComparison.Ordinal);
    }
}
