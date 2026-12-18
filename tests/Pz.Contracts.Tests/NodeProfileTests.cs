using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class NodeProfileTests
{
    private static NodeProfile Full() => new()
    {
        Mode = NodeProfile.ModeFull,
        RowCount = 1000,
        Sampled = true,
        DurationMs = 12,
        Columns =
        [
            new NodeProfileColumn
            {
                Name = "id", Type = "BIGINT", NullCount = 0, NullPct = 0, ApproxDistinct = 1000, Min = "1", Max = "1000",
                Mean = 500.5, P50 = "500",
            },
            new NodeProfileColumn
            {
                Name = "status", Type = "VARCHAR", NullCount = 10, NullPct = 1, ApproxDistinct = 2, Min = "closed", Max = "open",
                TopK = [new NodeProfileTopValue { Value = "open", Count = 700 }, new NodeProfileTopValue { Value = "closed", Count = 290 }],
            },
            new NodeProfileColumn
            {
                Name = "email", Type = "VARCHAR", NullCount = 1, NullPct = 0.1, ApproxDistinct = 990,
                Withheld = NodeProfileColumn.WithheldRedacted,
            },
        ],
    };

    private static string Document(NodeProfile? profile) => Encoding.UTF8.GetString(RunResultsJson.Write(new RunResults
    {
        RunId = "r1",
        Status = "success",
        StartedAt = "2026-01-01T00:00:00.000Z",
        Nodes = [new RunNodeResult { Id = "n1", Kind = "Pipeline", Name = "stg", Status = "success", Rows = 1000, Profile = profile }],
    }));

    [Fact]
    public void A_profile_round_trips_to_identical_bytes_and_validates_against_the_schema()
    {
        var json = Document(Full());

        var read = RunResultsJson.Read(json);

        Assert.Equal(json, Encoding.UTF8.GetString(RunResultsJson.Write(read)));
        var profile = read.Nodes[0].Profile!;
        Assert.Equal(1000, profile.RowCount);
        Assert.True(profile.Sampled);
        Assert.Equal(["open", "closed"], profile.Columns[1].TopK!.Select(v => v.Value));
        Assert.Equal(NodeProfileColumn.WithheldRedacted, profile.Columns[2].Withheld);
        WireShapeTests.AssertValid("run_results", json);
    }

    [Fact]
    public void A_node_without_a_profile_writes_no_profile_key()
    {
        var json = Document(null);

        Assert.DoesNotContain("profile", json, StringComparison.Ordinal);
        Assert.Null(RunResultsJson.Read(json).Nodes[0].Profile);
    }

    [Fact]
    public void A_skipped_profile_carries_its_reason_and_validates()
    {
        var json = Document(new NodeProfile { Status = NodeProfile.StatusSkipped, Reason = "timeout", DurationMs = 30000 });

        Assert.Contains("\"profile\":{\"status\":\"skipped\",\"reason\":\"timeout\",\"mode\":\"basic\",\"columns\":[],\"durationMs\":30000}",
            json, StringComparison.Ordinal);
        WireShapeTests.AssertValid("run_results", json);
    }

    [Fact]
    public void Fields_come_out_in_a_fixed_order()
    {
        var json = Document(Full());

        var order = new[] { "\"status\"", "\"mode\"", "\"rowCount\"", "\"sampled\"", "\"columns\"", "\"durationMs\"" }
            .Select(k => json.IndexOf(k, json.IndexOf("\"profile\"", StringComparison.Ordinal), StringComparison.Ordinal)).ToArray();
        Assert.Equal(order.Order(), order);
        Assert.Contains("\"name\":\"id\",\"type\":\"BIGINT\",\"nullCount\":0,\"nullPct\":0,\"approxDistinct\":1000,\"min\":\"1\",\"max\":\"1000\",\"mean\":500.5,\"p50\":\"500\"",
            json, StringComparison.Ordinal);
    }

    [Fact]
    public void Without_cell_values_keeps_counts_and_marks_the_columns_that_had_values()
    {
        var counts = Full().WithoutCellValues();

        Assert.All(counts.Columns, c =>
        {
            Assert.Null(c.Min);
            Assert.Null(c.Max);
            Assert.Null(c.Mean);
            Assert.Null(c.P50);
            Assert.Null(c.TopK);
        });
        Assert.Equal(1000, counts.Columns[0].ApproxDistinct);
        Assert.Equal(10, counts.Columns[1].NullCount);
        Assert.All(counts.Columns, c => Assert.Equal(NodeProfileColumn.WithheldRedacted, c.Withheld));
    }

    [Fact]
    public void Delta_reports_the_row_ratio_and_the_null_shift_of_shared_columns()
    {
        var before = new NodeProfile
        {
            RowCount = 100,
            Columns = [new NodeProfileColumn { Name = "a", Type = "INTEGER", NullCount = 1 },
                new NodeProfileColumn { Name = "gone", Type = "INTEGER", NullCount = 0 }],
        };
        var after = new NodeProfile
        {
            RowCount = 50,
            Columns = [new NodeProfileColumn { Name = "a", Type = "INTEGER", NullCount = 25, NullPct = 50 },
                new NodeProfileColumn { Name = "new", Type = "INTEGER", NullCount = 0 }],
        };

        var delta = ProfileDelta.Compare(before, after);

        Assert.Equal(0.5, delta.RowCountRatio);
        var shift = Assert.Single(delta.NullShifts);
        Assert.Equal("a", shift.Column);
        Assert.Equal(1, shift.BeforePct);
        Assert.Equal(50, shift.AfterPct);
        Assert.Equal(49, shift.Shift);
        Assert.Null(ProfileDelta.Compare(null, after).RowCountRatio);
    }

    [Fact]
    public void A_report_writes_snake_case_fields_with_history_and_delta()
    {
        var report = new ProfileReport("r2", "stg", "status", false, false, Full() with { Columns = [Full().Columns[1]] },
            [new ProfileHistoryPoint("r1", "2026-01-01T00:00:00.000Z", "computed", 900, 0.5)],
            new ProfileDelta(1.1111111, [new ColumnNullShift("status", 0.5, 1)]));
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            ProfileReportJson.WriteFields(json, report);
            json.WriteEndObject();
        }

        var text = Encoding.UTF8.GetString(buffer.WrittenSpan);

        Assert.StartsWith("{\"run_id\":\"r2\",\"node\":\"stg\",\"column\":\"status\",\"recomputed\":false,\"profile\":{", text, StringComparison.Ordinal);
        Assert.Contains("\"history\":[{\"run_id\":\"r1\",\"started_at\":\"2026-01-01T00:00:00.000Z\",\"status\":\"computed\",\"row_count\":900,\"null_pct\":0.5}]",
            text, StringComparison.Ordinal);
        Assert.EndsWith("\"delta\":{\"row_count_ratio\":1.111111,\"null_shifts\":[{\"column\":\"status\",\"before_pct\":0.5,\"after_pct\":1}]}}", text,
            StringComparison.Ordinal);
    }
}
