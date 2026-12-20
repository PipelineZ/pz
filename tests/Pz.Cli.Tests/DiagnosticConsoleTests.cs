using Pz.Cli.Commands;
using Pz.Cli.Rendering;
using Pz.Contracts;

namespace Pz.Cli.Tests;

/// <summary>The console text of a diagnostic: compiler style for a person (location, frame, caret, hint, first fix),
/// one line for a machine (<c>--log-format json</c>), and <c>pz validate --fix</c> applying the safe fixes.</summary>
[Collection("console-and-env-serialized")]
public sealed class DiagnosticConsoleTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-diag-" + Guid.NewGuid().ToString("N"));

    public DiagnosticConsoleTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static DiagnosticRange Range(int line, int col, int endCol) => new(new(line, col), new(line, endCol));

    private static Diagnostic Rename(string file = "project.yml") =>
        new("PZ0120", "engine: unknown key 'thread'", file, 3, "engine: accepts: threads")
        {
            Location = new DiagnosticLocation(file, Range(3, 3, 9)),
            Fixes = [new DiagnosticFix("Rename `thread` to `threads`", [new DiagnosticEdit(file, Range(3, 3, 9), "threads")])],
        };

    [Fact]
    public void A_ranged_error_reads_like_a_compiler()
    {
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: x\nengine:\n  thread: 2\n");

        var text = DiagnosticConsole.Render("error", Rename(), new(_dir, Compact: false), allFixes: false);

        Assert.Equal(
            """
            error PZ0120: engine: unknown key 'thread'
             --> project.yml:3:3
              |
            3 |   thread: 2
              |   ^^^^^^
              = hint: engine: accepts: threads
              = fix: rename `thread` to `threads` (pz validate --fix applies it)
            """.ReplaceLineEndings("\n"),
            text);
    }

    [Fact]
    public void Without_a_readable_file_the_location_still_says_where()
    {
        var text = DiagnosticConsole.Render("error", Rename(), new(_dir, Compact: false), allFixes: false);

        Assert.Contains(" --> project.yml:3:3", text);
        Assert.DoesNotContain("^", text);
    }

    [Fact]
    public void A_diagnostic_without_a_range_shows_file_and_line()
    {
        var d = new Diagnostic("PZ0201", "ref('x') names no pipeline", "pipelines/a.sql", 4, null);

        var text = DiagnosticConsole.Render("error", d, new(_dir, Compact: false), allFixes: false);

        Assert.Equal("error PZ0201: ref('x') names no pipeline\n --> pipelines/a.sql:4", text);
    }

    [Fact]
    public void Machine_mode_keeps_one_line_with_a_plain_hint_separator()
    {
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: x\nengine:\n  thread: 2\n");

        var error = DiagnosticConsole.Render("error", Rename(), new(_dir, Compact: true), allFixes: false);
        var warning = DiagnosticConsole.Render("warning", Rename(), new(_dir, Compact: true), allFixes: false);

        Assert.Equal(
            "error PZ0120: engine: unknown key 'thread' (project.yml:3), hint: engine: accepts: threads", error);
        Assert.Equal(
            "warning: PZ0120 engine: unknown key 'thread' (project.yml), hint: engine: accepts: threads", warning);
    }

    [Fact]
    public void A_choice_of_fixes_is_never_applied_and_show_fixes_lists_them()
    {
        var d = Rename() with { };
        d = d with
        {
            Fixes = [d.Fixes[0], new DiagnosticFix("Remove the key", [new DiagnosticEdit("project.yml", Range(3, 1, 12), "")])],
        };

        Assert.Null(DiagnosticConsole.SafeFix(d));
        var first = DiagnosticConsole.Render("error", d, new(_dir, false), allFixes: false);
        Assert.Contains("= fix: rename `thread` to `threads` (1 more: pz validate --show-fixes)", first);
        var all = DiagnosticConsole.Render("error", d, new(_dir, false), allFixes: true);
        Assert.Contains("= fix: rename `thread` to `threads`\n", all);
        Assert.Contains("= fix: remove the key", all);
        Assert.DoesNotContain("--fix applies", all);
    }

    [Fact]
    public void A_tab_indented_line_keeps_the_caret_under_the_range()
    {
        File.WriteAllText(Path.Combine(_dir, "a.sql"), "select\n\tbogus(1)\n");
        var d = new Diagnostic("PZ0401", "no function bogus", "a.sql", 2, null)
        {
            Location = new DiagnosticLocation("a.sql", Range(2, 2, 7)),
        };

        var text = DiagnosticConsole.Render("error", d, new(_dir, false), allFixes: false);

        Assert.Contains("2 | \tbogus(1)\n  | \t^^^^^", text);
    }

    [Theory]
    [InlineData("  password: hunter2", "  password: ***")]
    [InlineData("  client_secret: 'abc'", "  client_secret: ***")]
    [InlineData("  password: ${DB_PASSWORD}", "  password: ${DB_PASSWORD}")]
    [InlineData("  password: ${PREFIX}literal", "  password: ***")]
    [InlineData("  creds: { password: x, user: y }", "  creds: { password: ***")]
    [InlineData("  creds: { password: ${PW}, user: y }", "  creds: { password: ***")]
    [InlineData("  password: ${PW} # from the vault", "  password: ${PW} # from the vault")]
    [InlineData("  password: '${PW}'", "  password: '${PW}'")]
    [InlineData("  password: ${X},realsecret", "  password: ***")]
    [InlineData("  password: ${X}}secret", "  password: ***")]
    [InlineData("  password: ${X}]secret", "  password: ***")]
    [InlineData("  password: ${X}#secret", "  password: ***")]
    [InlineData("  dbpassword: x", "  dbpassword: ***")]
    [InlineData("  sas: x", "  sas: ***")]
    [InlineData("  my-api-key: x", "  my-api-key: ***")]
    [InlineData("    X-Api-Key: abc", "    X-Api-Key: ***")]
    [InlineData("    Authorization: Bearer abc", "    Authorization: ***")]
    [InlineData("  key: abc", "  key: ***")]
    [InlineData("  odbc: Driver=x;Server=h;PWD=p;", "  odbc: Driver=x;Server=h;PWD=***")]
    [InlineData("  url: https://me:pw@host/x", "  url: https://***@host/x")]
    [InlineData("  url: https://me:p/w@x@host/x", "  url: https://***@host/x")]
    [InlineData("ATTACH 'host=h password=p' AS db", "ATTACH 'host=h password=***")]
    [InlineData("CREATE SECRET s (TYPE s3, KEY_ID 'id', SECRET 'x')", "CREATE SECRET s (TYPE s3, KEY_ID 'id', SECRET ***")]
    [InlineData("  keys: [id]", "  keys: [id]")]
    [InlineData("  primary_key: id", "  primary_key: id")]
    [InlineData("select password_hash from users", "select password_hash from users")]
    public void A_frame_never_shows_a_credential(string line, string shown) =>
        Assert.Equal(shown, DiagnosticConsole.Mask(line));

    [Fact]
    public async Task Validate_fix_applies_a_safe_fix_and_validates_again()
    {
        var dir = TemplateCatalogTests.CopyTemplate("sample");
        Directory.Delete(_dir, recursive: true);
        Directory.Move(dir, _dir);
        var project = Path.Combine(_dir, "project.yml");
        File.WriteAllText(project, File.ReadAllText(project).Replace("  threads: 2", "  thread: 2"));
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (oldOut, oldErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        int exit;
        try
        {
            exit = await ValidateCommand.Execute(_dir, null, connect: false, noLockCheck: false, CancellationToken.None, fix: true);
        }
        finally
        {
            Console.SetOut(oldOut);
            Console.SetError(oldErr);
        }

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("  threads: 2", File.ReadAllText(project));
        Assert.Contains("fixed project.yml:", stdout.ToString());
        Assert.Contains("(PZ0120)", stdout.ToString());
        Assert.Contains("validation passed", stdout.ToString());
        Assert.Equal("", stderr.ToString());
    }
}
