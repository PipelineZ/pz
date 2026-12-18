using System.Text;
using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

public sealed class FixApplierTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-fixapplier", Guid.NewGuid().ToString("N"));

    public FixApplierTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static DiagnosticRange Range(int line, int col, int endLine, int endCol) =>
        new(new DiagnosticPosition(line, col), new DiagnosticPosition(endLine, endCol));

    private string Write(string file, string text, bool bom = false)
    {
        var path = Path.Combine(_dir, file);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, text, new UTF8Encoding(bom));
        return path;
    }

    [Fact]
    public void Edits_across_files_apply_together_and_keep_the_bom_and_line_endings()
    {
        var a = Write("a.sql", "select 1\r\nfrom x\r\n", bom: true);
        Write("b.yml", "k: v\n");
        var fix = new DiagnosticFix("both", [
            new DiagnosticEdit("a.sql", Range(2, 6, 2, 7), "y"),
            new DiagnosticEdit("b.yml", Range(1, 1, 1, 2), "key"),
            new DiagnosticEdit("new.sql", null, "select 2\n"),
        ]);

        var result = FixApplier.Apply(_dir, fix);

        Assert.True(result.Applied);
        Assert.Equal(["a.sql", "b.yml", "new.sql"], result.Files);
        var bytes = File.ReadAllBytes(a);
        Assert.Equal([0xEF, 0xBB, 0xBF], bytes[..3]);
        Assert.Equal("select 1\r\nfrom y\r\n", File.ReadAllText(a));
        Assert.Equal("key: v\n", File.ReadAllText(Path.Combine(_dir, "b.yml")));
        Assert.Equal("select 2\n", File.ReadAllText(Path.Combine(_dir, "new.sql")));
    }

    [Fact]
    public void An_edit_that_no_longer_fits_refuses_the_whole_fix_and_writes_nothing()
    {
        Write("a.sql", "select 1\n");
        Write("b.yml", "k: v\n");
        var fix = new DiagnosticFix("stale", [
            new DiagnosticEdit("a.sql", Range(1, 1, 1, 7), "SELECT"),
            new DiagnosticEdit("b.yml", Range(5, 1, 5, 2), "x"),
        ]);

        var result = FixApplier.Apply(_dir, fix);

        Assert.Equal(PzErrorCode.FixNotApplicable, result.Error!.Code);
        Assert.Equal("select 1\n", File.ReadAllText(Path.Combine(_dir, "a.sql")));
    }

    [Fact]
    public void Overlapping_edits_a_file_to_create_that_exists_and_paths_outside_the_project_are_refused()
    {
        Write("a.sql", "select 1\n");
        Assert.Equal(PzErrorCode.FixNotApplicable, FixApplier.Apply(_dir, new DiagnosticFix("o", [
            new DiagnosticEdit("a.sql", Range(1, 1, 1, 5), ""),
            new DiagnosticEdit("a.sql", Range(1, 3, 1, 7), ""),
        ])).Error!.Code);
        Assert.Equal(PzErrorCode.FixNotApplicable,
            FixApplier.Apply(_dir, new DiagnosticFix("c", [new DiagnosticEdit("a.sql", null, "x")])).Error!.Code);
        Assert.Equal(PzErrorCode.FixNotApplicable,
            FixApplier.Apply(_dir, new DiagnosticFix("p", [new DiagnosticEdit("../escape.sql", null, "x")])).Error!.Code);
        Assert.Equal(PzErrorCode.FixNotApplicable,
            FixApplier.Apply(_dir, new DiagnosticFix("s", [new DiagnosticEdit(".pz/state.json", null, "x")])).Error!.Code);
        Assert.Equal("select 1\n", File.ReadAllText(Path.Combine(_dir, "a.sql")));
    }

    [Fact]
    public void A_write_that_fails_part_way_puts_the_files_already_written_back()
    {
        Write("a.sql", "select 1\n");
        Write("blocker", "i am a file, not a directory");
        var fix = new DiagnosticFix("partial", [
            new DiagnosticEdit("a.sql", Range(1, 1, 1, 7), "SELECT"),
            new DiagnosticEdit("blocker/new.sql", null, "x"),
        ]);

        var result = FixApplier.Apply(_dir, fix);

        Assert.Equal(PzErrorCode.FixNotApplicable, result.Error!.Code);
        Assert.Equal("select 1\n", File.ReadAllText(Path.Combine(_dir, "a.sql")));
    }
}
