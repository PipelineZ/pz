using Pz.Contracts;

namespace Pz.Host.Tests;

/// <summary>What a sandbox run says a change does to each output: a real run records the columns it wrote, a sandbox run
/// diffs against them (or, with <c>compare</c>, against the real target's own columns), and the report carries a
/// plain-language summary that is no part of the effects hash.</summary>
[Collection("console-serialized")]
public sealed class ChangeReportSummaryTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-summary-tests", Guid.NewGuid().ToString("N"));

    public ChangeReportSummaryTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: summary_tests\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "o.csv"), "id,amount\n1,10\n2,20\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: o.csv\n        format: csv\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        Pipeline("select id, amount from {{ source('raw', 'orders') }}");
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private void Pipeline(string select) => File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
        "INSERT INTO {{ sink('out', 'mart', format: 'csv', strategy: 'replace') }}\n" + select + "\n");

    private async Task<RunOutcome> RunAsync(RunRequest request)
    {
        var opened = new PzHost().Open(_work);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        var result = await session.RunAsync(request, null, CancellationToken.None);
        Assert.True(result.Ok, string.Join("; ", result.Errors));
        Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
        return result.Value!;
    }

    private Task<RunOutcome> Real() => RunAsync(new RunRequest { All = true });

    private async Task<ChangeReport> Sandbox(bool compare = false) =>
        (await RunAsync(new RunRequest { Mode = RunMode.Sandbox, All = true, Compare = compare })).Report!;

    private string SinkSchemaFile => Path.Combine(_work, ".pz", "state", "sink_schemas.json");

    [Fact]
    public async Task A_first_ever_run_has_no_baseline_and_says_so()
    {
        var report = await Sandbox();

        var output = Assert.Single(report.Summary!.Outputs);
        Assert.Equal("none", output.Baseline);
        Assert.Equal("none", Assert.Single(report.Schema.Sinks).Baseline);
        Assert.Empty(output.ColumnsAdded);
        Assert.Equal(2, output.Rows);
        Assert.Contains("mart: no recorded schema to compare with; writes 2 columns; 2 rows", output.Line, StringComparison.Ordinal);
        Assert.Equal("1 has no recorded schema to compare with", report.Summary.Headline);
    }

    [Fact]
    public async Task A_real_run_records_the_sink_columns_and_a_sandbox_run_does_not_touch_them()
    {
        Assert.False(File.Exists(SinkSchemaFile));
        await Real();
        Assert.True(File.Exists(SinkSchemaFile));
        Assert.False(File.Exists(Path.Combine(_work, ".pz", "state", "schemas.json")), "sink columns are not source baselines");
        var recorded = File.ReadAllBytes(SinkSchemaFile);

        Pipeline("select id, amount, 1 as extra from {{ source('raw', 'orders') }}");
        await Sandbox();

        Assert.Equal(recorded, File.ReadAllBytes(SinkSchemaFile));
    }

    [Fact]
    public async Task A_sandbox_of_a_change_that_adds_a_column_reports_it_against_the_last_real_run()
    {
        await Real();
        Pipeline("select id, amount, count(*) over () as n from {{ source('raw', 'orders') }}");

        var report = await Sandbox();

        var output = Assert.Single(report.Summary!.Outputs);
        Assert.Equal("last_run", output.Baseline);
        var added = Assert.Single(output.ColumnsAdded);
        Assert.Equal("n", added.Name);
        Assert.Equal("BIGINT", added.Type);
        Assert.Empty(output.ColumnsRemoved);
        Assert.Empty(output.TypesChanged);
        Assert.Equal("mart: adds n (BIGINT); 2 rows", output.Line);
        Assert.Equal("1 of 1 output changes shape", report.Summary.Headline);
        Assert.Equal(["n"], report.Schema.Sinks[0].Diff!.Added);
    }

    [Fact]
    public async Task Compare_diffs_against_the_real_target_and_shows_its_row_count()
    {
        await Real();
        Pipeline("select id, amount, count(*) over () as n from {{ source('raw', 'orders') }}");

        var report = await Sandbox(compare: true);

        var output = Assert.Single(report.Summary!.Outputs);
        Assert.Equal("real_target", output.Baseline);
        Assert.Equal("real_target", report.Schema.Sinks[0].Baseline);
        Assert.Equal(["n"], output.ColumnsAdded.Select(c => c.Name));
        Assert.Equal(2, output.Rows);
        Assert.Equal(2, output.RealRows);
        Assert.Equal("mart: adds n (BIGINT); 2 rows (real 2)", output.Line);
    }

    [Fact]
    public async Task Compare_follows_a_sinks_own_path()
    {
        File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
            "INSERT INTO {{ sink('out', 'mart', format: 'csv', strategy: 'replace', path: 'custom/dir') }}\n" +
            "select id, amount from {{ source('raw', 'orders') }}\n");
        await Real();
        File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
            "INSERT INTO {{ sink('out', 'mart', format: 'csv', strategy: 'replace', path: 'custom/dir') }}\n" +
            "select id from {{ source('raw', 'orders') }}\n");

        var output = Assert.Single((await Sandbox(compare: true)).Summary!.Outputs);

        Assert.Equal("real_target", output.Baseline);
        Assert.Equal(2, output.RealRows);
        Assert.Equal(["amount"], output.ColumnsRemoved);
    }

    [Fact]
    public async Task Compare_prefers_the_real_target_over_a_stale_record()
    {
        await Real();
        // The recorded last write says "id, amount"; someone then rewrote the target outside pz with one more column.
        File.WriteAllText(Path.Combine(_work, "out", "mart", "mart.csv"), "id,amount,legacy\n1,10,a\n2,20,b\n");

        var report = await Sandbox(compare: true);

        var output = Assert.Single(report.Summary!.Outputs);
        Assert.Equal("real_target", output.Baseline);
        Assert.Equal(["legacy"], output.ColumnsRemoved);
    }

    [Fact]
    public async Task A_removed_column_and_a_changed_type_are_listed()
    {
        await Real();
        Pipeline("select id, cast(amount as varchar) as amount from {{ source('raw', 'orders') }}");
        var retyped = (await Sandbox()).Summary!.Outputs[0];
        var change = Assert.Single(retyped.TypesChanged);
        Assert.Equal(("amount", "BIGINT", "VARCHAR"), (change.Name, change.From, change.To));
        Assert.Equal("mart: changes amount (BIGINT to VARCHAR); 2 rows", retyped.Line);

        Pipeline("select id from {{ source('raw', 'orders') }}");
        var removed = (await Sandbox()).Summary!.Outputs[0];
        Assert.Equal(["amount"], removed.ColumnsRemoved);
        Assert.Equal("mart: removes amount; 2 rows", removed.Line);
    }

    [Fact]
    public async Task An_unchanged_output_says_the_columns_are_the_same()
    {
        await Real();

        var report = await Sandbox();

        Assert.Equal("mart: same 2 columns; 2 rows", report.Summary!.Outputs[0].Line);
        Assert.Equal("1 keeps the same columns", report.Summary.Headline);
    }

    [Fact]
    public async Task The_summary_is_not_part_of_the_effects_hash()
    {
        var before = await Sandbox();
        await Real();
        var after = await Sandbox(compare: true);

        Assert.NotEqual(before.Summary!.Outputs[0].Line, after.Summary!.Outputs[0].Line);
        Assert.Equal(EffectsHasher.Hash(before.Effects.HashInputs), EffectsHasher.Hash(after.Effects.HashInputs));
        Assert.Equal(
            EffectsHasher.Hash(after.Effects.HashInputs),
            EffectsHasher.Hash((after with { Summary = null }).Effects.HashInputs));
    }

    [Fact]
    public async Task The_summary_survives_the_written_file_round_trip()
    {
        await Real();
        var outcome = await RunAsync(new RunRequest { Mode = RunMode.Sandbox, All = true });

        var path = Path.Combine(_work, ".pz", "sandbox", outcome.RunId!, "change_report.json");
        var bytes = File.ReadAllBytes(path);

        Assert.Equal(outcome.Report!.Summary!.Headline, ChangeReportReader.Read(bytes).Summary!.Headline);
        Assert.Equal(bytes, ChangeReportWriter.Write(ChangeReportReader.Read(bytes)));
    }
}
