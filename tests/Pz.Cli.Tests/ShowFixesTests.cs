using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>Fixes appear in <c>--json</c> always; in text an error shows its first fix, and <c>--show-fixes</c> adds
/// the rest without changing anything else.</summary>
[Collection("console-and-env-serialized")]
public class ShowFixesTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-showfixes", Guid.NewGuid().ToString("N"));

    public ShowFixesTests()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: t\nversion: \"1\"\n");
        File.WriteAllText(Path.Combine(_dir, "connections.yml"), "crm:\n  connector: localfiles\n  root: /data\n");
        File.WriteAllText(Path.Combine(_dir, "pipelines", "a.sql"),
            "select * from {{ source('crm',\n  'orders') }}\n");
    }

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private (int Exit, string Stdout, string Stderr) Run(params string[] args)
    {
        var (stdout, stderr) = (new StringWriter(), new StringWriter());
        var (originalOut, originalError) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        try
        {
            return (CliApp.Build().Parse(args).Invoke(), stdout.ToString(), stderr.ToString());
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalError);
        }
    }

    private static string[] Lines(string text) => text.Split(["\r\n", "\n"], StringSplitOptions.RemoveEmptyEntries);

    [Theory]
    [InlineData("validate")]
    [InlineData("compile")]
    public void An_error_shows_its_first_fix_and_show_fixes_lists_them_all(string verb)
    {
        var plain = Run(verb, "--project", _dir);
        var shown = Run(verb, "--project", _dir, "--show-fixes");

        Assert.Equal(ExitCodes.ConfigError, plain.Exit);
        Assert.Equal(ExitCodes.ConfigError, shown.Exit);
        static bool IsFix(string line) => line.TrimStart().StartsWith("= fix:", StringComparison.Ordinal);
        // One fix only, a single edit: both modes show it, marked as one `pz validate --fix` applies.
        Assert.Equal(["  = fix: put the source() call on one line"], Lines(plain.Stderr).Where(IsFix).Select(StripMark));
        Assert.Equal(Lines(plain.Stderr), Lines(shown.Stderr));
        Assert.Contains("error PZ0104: ", plain.Stderr, StringComparison.Ordinal);
        Assert.Contains(" --> pipelines/a.sql:1:", plain.Stderr, StringComparison.Ordinal);
    }

    private static string StripMark(string line) => line.Replace(" (pz validate --fix applies it)", "", StringComparison.Ordinal);

    [Fact]
    public void Json_carries_the_range_and_the_edit()
    {
        var result = Run("validate", "--project", _dir, "--json");

        using var doc = JsonDocument.Parse(result.Stdout);
        var error = doc.RootElement.GetProperty("errors")[0];
        Assert.Equal("pipelines/a.sql", error.GetProperty("location").GetProperty("file").GetString());
        var edit = error.GetProperty("fixes")[0].GetProperty("edits")[0];
        Assert.Equal("pipelines/a.sql", edit.GetProperty("file").GetString());
        Assert.Equal("'crm', 'orders'", edit.GetProperty("newText").GetString());
    }
}
