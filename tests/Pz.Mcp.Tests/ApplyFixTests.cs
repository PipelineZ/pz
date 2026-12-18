using System.Text.Json;
using Pz.Core.Validation;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>pz_apply_fix: the diagnostic is found again from the files, its fix is applied as range edits, and a
/// diagnostic the files no longer produce is refused with nothing written.</summary>
public class ApplyFixTests
{
    private const string Split = "INSERT INTO {{ sink('out',\n  'x', format: 'csv') }}\nselect * from {{ ref('stg_orders') }}\n";

    private static async Task<JsonElement> Apply(TempProject p, string? code = null, string? fingerprint = null,
        string? file = null, int? line = null, int fixIndex = 0) =>
        JsonDocument.Parse(await AuthoringTools.ApplyFixAsync(
            p.Dir, fingerprint, code, file, line, fixIndex, new Pz.Host.PzHost(), CancellationToken.None)).RootElement;

    [Fact]
    public async Task A_reported_fix_is_applied_and_the_project_self_verifies()
    {
        using var p = new TempProject();
        p.WritePipeline("bad", Split);

        var result = await Apply(p, code: PzErrorCode.TemplateError, file: "pipelines/bad.sql");

        Assert.True(result.GetProperty("ok").GetBoolean(), result.ToString());
        Assert.True(result.GetProperty("applied").GetBoolean());
        Assert.Equal(["pipelines/bad.sql"],
            result.GetProperty("result").GetProperty("files").EnumerateArray().Select(e => e.GetString()));
        Assert.Contains("sink('out', 'x', format: 'csv')", File.ReadAllText(Path.Combine(p.Dir, "pipelines", "bad.sql")));
    }

    [Fact]
    public async Task A_fingerprint_names_the_diagnostic_as_well_as_code_and_file()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "project.yml"), "name: t\nversio: \"1\"\n");
        var hits = await Apply(p, fingerprint: "fp1:0000000000000000");
        Assert.Equal(PzErrorCode.FixNotApplicable, hits.GetProperty("errors")[0].GetProperty("code").GetString());

        var result = await Apply(p, code: PzErrorCode.YamlShape, file: "project.yml");

        Assert.True(result.GetProperty("ok").GetBoolean(), result.ToString());
        Assert.Contains("version:", File.ReadAllText(Path.Combine(p.Dir, "project.yml")));
    }

    [Fact]
    public async Task A_diagnostic_the_files_no_longer_produce_is_refused_and_nothing_is_written()
    {
        using var p = new TempProject();
        p.WritePipeline("bad", Split);
        var first = await Apply(p, code: PzErrorCode.TemplateError);
        Assert.True(first.GetProperty("ok").GetBoolean());
        var after = File.ReadAllText(Path.Combine(p.Dir, "pipelines", "bad.sql"));

        var again = await Apply(p, code: PzErrorCode.TemplateError);

        Assert.False(again.GetProperty("applied").GetBoolean());
        Assert.Equal(PzErrorCode.FixNotApplicable, again.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.Equal(after, File.ReadAllText(Path.Combine(p.Dir, "pipelines", "bad.sql")));
    }

    [Fact]
    public async Task No_identifier_and_a_fix_index_out_of_range_are_refused()
    {
        using var p = new TempProject();
        p.WritePipeline("bad", Split);

        var none = await Apply(p);
        var range = await Apply(p, code: PzErrorCode.TemplateError, fixIndex: 3);

        Assert.Equal(PzErrorCode.FixNotApplicable, none.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.Equal(PzErrorCode.FixNotApplicable, range.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.Contains("\n  'x'", File.ReadAllText(Path.Combine(p.Dir, "pipelines", "bad.sql")));
    }
}
