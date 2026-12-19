using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>What `pz run --sandbox` prints: text mode opens with the report's headline and one line per output, and
/// json mode writes run events only (the stream ends with <c>change_report_written</c>, which names the file).</summary>
[Collection("console-and-env-serialized")]
public sealed class SandboxReportOutputTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-sandbox-output", Guid.NewGuid().ToString("N"));

    public SandboxReportOutputTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: sandbox_output\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "o.csv"), "id,amount\n1,10\n2,20\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: o.csv\n        format: csv\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        Pipeline("select id, amount");
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private void Pipeline(string select) => File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
        "INSERT INTO {{ sink('out', 'mart', format: 'csv', strategy: 'replace') }}\n" + select +
        " from {{ source('raw', 'orders') }}\n");

    private static (int Exit, string Out) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        int exit;
        try { exit = CliApp.Build().Parse(args).Invoke(); }
        finally { Console.SetOut(originalOut); Console.SetError(originalErr); }

        return (exit, stdout.ToString().ReplaceLineEndings("\n"));
    }

    [Fact]
    public void Text_output_starts_the_report_with_the_headline_and_a_line_per_output()
    {
        Assert.Equal(ExitCodes.Ok, Run("run", "--all", "--project", _work).Exit);
        Pipeline("select id, amount, id * 2 as doubled");

        var (exit, output) = Run("run", "--all", "--sandbox", "--project", _work);

        Assert.Equal(ExitCodes.Ok, exit);
        var lines = output.Split('\n');
        var headline = Array.IndexOf(lines, "1 of 1 output changes shape");
        Assert.True(headline >= 0, output);
        Assert.Equal("  mart: adds doubled (BIGINT); 2 rows", lines[headline + 1]);
        Assert.Equal("Effects", lines[headline + 2]);
    }

    [Fact]
    public void Json_output_is_only_run_events_and_ends_with_the_report_event()
    {
        var (exit, output) = Run("run", "--all", "--sandbox", "--project", _work, "--log-format", "json");

        Assert.Equal(ExitCodes.Ok, exit);
        var lines = output.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.NotEmpty(lines);
        foreach (var line in lines)
        {
            using var doc = JsonDocument.Parse(line);
            Assert.True(doc.RootElement.TryGetProperty("event", out _), line);
            Assert.False(doc.RootElement.TryGetProperty("schema_version", out _), line);
        }

        using var last = JsonDocument.Parse(lines[^1]);
        Assert.Equal("change_report_written", last.RootElement.GetProperty("event").GetString());
        var path = Path.Combine(_work, last.RootElement.GetProperty("path").GetString()!);
        Assert.True(File.Exists(path));
    }
}
