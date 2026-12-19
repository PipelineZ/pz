using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class ChangeReportTests
{
    private static ChangeReport Sample(bool withCompare = true) => new()
    {
        RunId = "20261218T100000000Z-ab12",
        Project = "sample",
        GeneratedAt = "2026-12-18T10:00:00.000Z",
        Slice = 10,
        Effects = new ChangeEffects
        {
            Sinks =
            [
                new ChangeSinkEffect
                {
                    Name = "lake.orders", Output = "orders", Connection = "lake", Connector = "postgres",
                    RealTarget = "postgres:lake/orders", Strategy = "merge", MergeKeys = ["id"], Duplicates = "latest",
                    RowsWouldWrite = 10, Sliced = true, SandboxPath = ".pz/sandbox/x/sandbox.duckdb#lake__orders",
                    Status = "success",
                },
            ],
            Sources =
            [
                new ChangeSourceEffect
                {
                    Name = "raw.orders", Connection = "raw", ReadShape = "incremental", RowsLanded = 10,
                    Watermark = new ChangeWatermark { Column = "updated_at", From = "2026-12-01", To = "2026-12-17", Sliced = true },
                },
            ],
            StateOps = [new ChangeStateOp { Op = "watermark_advance", Target = "raw.orders", WouldApply = true }],
            HashInputs =
            [
                new ChangeEffectItem { Kind = "sink_write", NodeId = "abc", Target = "lake/orders", Strategy = "merge", MergeKeys = ["id"] },
                new ChangeEffectItem { Kind = "watermark_advance", NodeId = "def", Target = "raw.orders" },
            ],
        },
        Schema = new ChangeSchema
        {
            Sinks =
            [
                new ChangeSinkSchema
                {
                    Output = "orders", Connection = "lake",
                    Columns = [new NodeColumn { Name = "id", Type = "BIGINT" }, new NodeColumn { Name = "discount", Type = "DOUBLE" }],
                    Baseline = "last_run",
                    Diff = new ChangeSchemaDiff
                    {
                        Added = ["discount"], Removed = [],
                        TypeChanged = [new ChangeTypeChange { Name = "id", From = "INTEGER", To = "BIGINT" }],
                    },
                },
            ],
        },
        Data = new ChangeData
        {
            Checks = [new ChangeCheck { Name = "unique_id", Status = "failed", Message = "2 duplicate rows" }],
            Samples =
            [
                new ChangeSample
                {
                    Output = "orders", Columns = ["id", "email"], Redacted = ["email"],
                    Rows = ChangeSample.CellsToJson([[new PreviewCell(PreviewCellKind.Number, "1"), new PreviewCell(PreviewCellKind.Text, "•••")]]),
                },
            ],
            Notes = ["sliced"],
        },
        Plan = new ChangePlan
        {
            Edges = [new ChangePlanEdge { Node = "lake.orders", RealStrategy = "native_copy", SandboxStrategy = "native_copy", ReasonCode = "static_capabilities" }],
            MemoryBudgetBytes = 1024,
            Warnings = [new ChangePlanWarning { Code = "force_universal_ignored", Text = "ignored" }],
        },
        Compare = withCompare
            ? new ChangeCompare { Sinks = [new ChangeCompareSink { Output = "orders", Status = "ok", RealRows = 100, SandboxRows = 10, RowCountDelta = -90 }] }
            : null,
        Summary = new ChangeSummary
        {
            Headline = "1 of 1 output changes shape",
            Outputs =
            [
                new ChangeSummaryOutput
                {
                    Output = "orders",
                    Line = "orders: adds n (BIGINT); removes old; changes amount (BIGINT to DOUBLE); 10 rows (real 100)",
                    ColumnsAdded = [new NodeColumn { Name = "n", Type = "BIGINT" }],
                    ColumnsRemoved = ["old"],
                    TypesChanged = [new ChangeTypeChange { Name = "amount", From = "BIGINT", To = "DOUBLE" }],
                    Rows = 10,
                    RealRows = 100,
                    Baseline = "real_target",
                },
            ],
        },
    };

    [Fact]
    public void The_writer_is_byte_stable_lf_with_a_final_newline_and_the_reader_round_trips_it()
    {
        var bytes = ChangeReportWriter.Write(Sample());
        var text = Encoding.UTF8.GetString(bytes);

        Assert.DoesNotContain('\r', text);
        Assert.EndsWith("}\n", text, StringComparison.Ordinal);
        Assert.Equal(bytes, ChangeReportWriter.Write(Sample()));
        Assert.Equal(bytes, ChangeReportWriter.Write(ChangeReportReader.Read(bytes)));

        var read = ChangeReportReader.Read(bytes);
        Assert.Equal(10, read.Slice);
        Assert.Equal("merge", read.Effects.Sinks[0].Strategy);
        Assert.Equal(-90, read.Compare!.Sinks[0].RowCountDelta);
        var output = read.Summary!.Outputs[0];
        Assert.Equal("1 of 1 output changes shape", read.Summary.Headline);
        Assert.Equal(("n", "BIGINT"), (output.ColumnsAdded[0].Name, output.ColumnsAdded[0].Type));
        Assert.Equal(["old"], output.ColumnsRemoved);
        Assert.Equal("DOUBLE", output.TypesChanged[0].To);
        Assert.Equal((10L, 100L, "real_target"), (output.Rows, output.RealRows, output.Baseline));
        Assert.Equal(JsonValueKind.Number, read.Data.Samples![0].Rows[0][0].ValueKind);
    }

    [Fact]
    public void Optional_members_are_omitted_and_the_compact_form_is_one_line()
    {
        var bare = Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample() with { Summary = null }));
        Assert.DoesNotContain("\"summary\"", bare, StringComparison.Ordinal);
        Assert.Null(ChangeReportReader.Read(bare).Summary);
        var text = Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample(withCompare: false)));
        Assert.DoesNotContain("\"compare\"", text, StringComparison.Ordinal);

        var line = Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample(), indented: false));
        Assert.DoesNotContain('\n', line);
        Assert.Equal(ChangeReportReader.Read(line).RunId, Sample().RunId);
    }

    [Fact]
    public void A_report_validates_against_the_change_report_schema_and_a_malformed_one_does_not()
    {
        WireShapeTests.AssertValid("change_report", Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample())));
        WireShapeTests.AssertValid("change_report", Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample(withCompare: false))));
        Assert.Throws<Xunit.Sdk.TrueException>(
            () => WireShapeTests.AssertValid("change_report", """{"schema_version":1,"run_id":"x"}"""));
    }

    [Fact]
    public void The_reader_skips_members_a_newer_writer_added_and_refuses_malformed_input()
    {
        var json = Encoding.UTF8.GetString(ChangeReportWriter.Write(Sample())).Replace(
            "\"schema_version\": 1,", "\"schema_version\": 1,\n  \"future\": {\"a\": 1},", StringComparison.Ordinal);

        Assert.Equal("sample", ChangeReportReader.Read(json).Project);
        Assert.Throws<JsonException>(() => ChangeReportReader.Read("{"));
        Assert.Null(ChangeReportReader.ReadFile(Path.Combine(Path.GetTempPath(), "pz-no-such-report.json")));
    }
}
