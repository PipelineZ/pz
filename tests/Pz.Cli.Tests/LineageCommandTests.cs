using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`pz lineage`: the text tree, the `--json` envelope (one stdout line, the pz_lineage envelope) and its
/// exit codes. Joins "console-and-env-serialized" because it redirects Console.Out/Error.</summary>
[Collection("console-and-env-serialized")]
public sealed class LineageCommandTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-lineage-cli", Guid.NewGuid().ToString("N"));

    public LineageCommandTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: lineage_cli\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: o.csv\n        format: csv\n" +
            "        columns:\n          id: bigint\n          amount: double\n          tax: double\n          status: varchar\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "stg_orders.sql"),
            "select id, amount + tax as gross from {{ source('raw', 'orders') }} where status = 'ok'\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
            "INSERT INTO {{ sink('out', 'mart', format: 'csv') }}\nselect sum(gross) as total from {{ ref('stg_orders') }}\n");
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
    public void A_column_prints_the_upstream_tree_and_what_depends_on_it()
    {
        var (exit, output, _) = Run("lineage", "stg_orders.gross", "--project", _work);

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.StartsWith("stg_orders.gross  (pipeline)\nupstream:\n", output, StringComparison.Ordinal);
        Assert.Contains("  stg_orders.gross <- [derived] raw.orders.amount, raw.orders.tax\n", output, StringComparison.Ordinal);
        Assert.Contains("stg_orders.gross -> [aggregated] mart.total\n", output, StringComparison.Ordinal);
    }

    [Fact]
    public void A_node_defaults_to_upstream_and_lists_the_columns_that_only_filter_rows()
    {
        var (exit, output, _) = Run("lineage", "stg_orders", "--project", _work);

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.DoesNotContain("downstream:", output, StringComparison.Ordinal);
        Assert.Contains("stg_orders <- [filter] raw.orders.status\n", output, StringComparison.Ordinal);
    }

    [Fact]
    public void Json_is_one_line_with_the_edges_and_the_nodes_they_name()
    {
        var (exit, output, _) = Run("lineage", "out.mart", "--project", _work, "--json", "--depth", "2");

        Assert.Equal(ExitCodes.Ok, exit);
        var line = Assert.Single(output.Split('\n', StringSplitOptions.RemoveEmptyEntries));
        using var doc = JsonDocument.Parse(line);
        var result = doc.RootElement.GetProperty("result");
        Assert.Equal("out.mart", result.GetProperty("name").GetString());
        Assert.Equal("upstream", result.GetProperty("direction").GetString());
        Assert.All(result.GetProperty("edges").EnumerateArray(), e => Assert.True(e.GetProperty("depth").GetInt32() <= 2));
    }

    [Fact]
    public void An_unknown_node_is_exit_two_with_the_code_in_both_modes()
    {
        var (textExit, _, err) = Run("lineage", "stg_ordrs", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, textExit);
        Assert.Contains("PZ0630", err, StringComparison.Ordinal);
        Assert.Contains("stg_orders", err, StringComparison.Ordinal);

        var (jsonExit, output, _) = Run("lineage", "stg_ordrs", "--project", _work, "--json");
        Assert.Equal(ExitCodes.ConfigError, jsonExit);
        using var doc = JsonDocument.Parse(Assert.Single(output.Split('\n', StringSplitOptions.RemoveEmptyEntries)));
        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0630", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }

    [Fact]
    public void Both_directions_at_once_and_an_unknown_column_are_exit_two()
    {
        var (both, _, bothErr) = Run("lineage", "stg_orders", "--upstream", "--downstream", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, both);
        Assert.Contains("PZ0632", bothErr, StringComparison.Ordinal);

        var (column, _, columnErr) = Run("lineage", "stg_orders.gros", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, column);
        Assert.Contains("PZ0631", columnErr, StringComparison.Ordinal);
        Assert.Contains("did you mean 'gross'", columnErr, StringComparison.Ordinal);
    }
}
