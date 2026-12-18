using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`pz fmt`: --check writes nothing and exits 1 when a file would change, the default writes in place and a
/// second run finds nothing to do, --json is the MCP envelope with the edits in the fix shape.</summary>
[Collection("console-and-env-serialized")]
public sealed class FmtCommandTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-fmt-cli-tests", Guid.NewGuid().ToString("N"));

    private const string Unordered = "raw:\n  root: data\n  connector: localfiles\n";
    private const string Ordered = "raw:\n  connector: localfiles\n  root: data\n";

    public FmtCommandTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: fmt-cli\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"), Unordered);
        File.WriteAllText(Path.Combine(_work, "pipelines", "a.sql"), "select * from {{ source('raw', 'a', format: 'csv') }}\n");
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
    }

    private static (int Exit, string Out, string Err) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        try
        {
            return (CliApp.Build().Parse(args).Invoke(), stdout.ToString(), stderr.ToString());
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }
    }

    [Fact]
    public void Check_prints_the_diff_exits_1_and_writes_nothing()
    {
        var (exit, stdout, _) = Run("fmt", "--check", "--project", _work);

        Assert.Equal(ExitCodes.NodeFailures, exit);
        Assert.Contains("--- a/connections.yml", stdout, StringComparison.Ordinal);
        Assert.Contains("-  root: data", stdout, StringComparison.Ordinal);
        Assert.Equal(Unordered, File.ReadAllText(Path.Combine(_work, "connections.yml")));
        Assert.Contains("format: 'csv'", File.ReadAllText(Path.Combine(_work, "pipelines", "a.sql")), StringComparison.Ordinal);
    }

    [Fact]
    public void Default_writes_in_place_and_a_second_run_and_check_find_nothing()
    {
        var (exit, stdout, _) = Run("fmt", "--project", _work, "--explain");

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("formatted 2 file(s)", stdout, StringComparison.Ordinal);
        Assert.Contains("moved:", stdout, StringComparison.Ordinal);
        Assert.StartsWith("raw:\n  connector: localfiles\n  root: data\n  entities:\n    a:\n      read:\n        format: csv\n",
            File.ReadAllText(Path.Combine(_work, "connections.yml")), StringComparison.Ordinal);
        Assert.Equal("select * from {{ source('raw', 'a') }}\n", File.ReadAllText(Path.Combine(_work, "pipelines", "a.sql")));

        var (again, againOut, _) = Run("fmt", "--check", "--project", _work);
        Assert.Equal(ExitCodes.Ok, again);
        Assert.Contains("already formatted", againOut, StringComparison.Ordinal);
    }

    [Fact]
    public void Json_is_the_envelope_with_the_edits_in_the_fix_shape()
    {
        var (exit, stdout, _) = Run("fmt", "--check", "--json", "--project", _work);

        Assert.Equal(ExitCodes.NodeFailures, exit);
        using var doc = JsonDocument.Parse(stdout);
        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.False(doc.RootElement.GetProperty("applied").GetBoolean());
        var result = doc.RootElement.GetProperty("result");
        Assert.True(result.GetProperty("changed").GetBoolean());
        var edits = result.GetProperty("fix").GetProperty("edits");
        Assert.Equal("connections.yml", edits[0].GetProperty("file").GetString());
        Assert.Equal(2, edits[0].GetProperty("range").GetProperty("start").GetProperty("line").GetInt32());
        Assert.Equal(Unordered, File.ReadAllText(Path.Combine(_work, "connections.yml")));
    }

    [Fact]
    public void A_project_that_does_not_compile_exits_2()
    {
        File.WriteAllText(Path.Combine(_work, "pipelines", "a.sql"), "select * from {{ source('nowhere', 'a') }}\n");

        var (exit, _, stderr) = Run("fmt", "--project", _work);

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Contains("error PZ", stderr, StringComparison.Ordinal);
        Assert.Equal(Unordered, File.ReadAllText(Path.Combine(_work, "connections.yml")));
    }
}
