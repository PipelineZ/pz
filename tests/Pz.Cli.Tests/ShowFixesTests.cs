using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>Fixes appear in <c>--json</c> always and in text only under <c>--show-fixes</c>: the text of an error
/// is the same bytes with or without the fixes existing.</summary>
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
    public void Show_fixes_adds_only_the_fix_lines_to_the_error_text(string verb)
    {
        var plain = Run(verb, "--project", _dir);
        var shown = Run(verb, "--project", _dir, "--show-fixes");

        Assert.Equal(ExitCodes.ConfigError, plain.Exit);
        Assert.Equal(ExitCodes.ConfigError, shown.Exit);
        Assert.DoesNotContain("fix:", plain.Stderr, StringComparison.Ordinal);
        var withFixes = Lines(shown.Stderr);
        Assert.Equal(["  fix: Put the source() call on one line"], withFixes.Where(l => l.StartsWith("  fix:", StringComparison.Ordinal)));
        Assert.Equal(Lines(plain.Stderr), withFixes.Where(l => !l.StartsWith("  fix:", StringComparison.Ordinal)));
    }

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
