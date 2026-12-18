using Pz.Cli.Commands;
using Pz.Contracts;

namespace Pz.Cli.Tests;

[Collection("console-and-env-serialized")]
public class ProfileCommandTests
{
    private static ProfileReport Report(bool countsOnly = false) => new("run-2", "stg_orders", null, false, countsOnly,
        new NodeProfile
        {
            Mode = NodeProfile.ModeFull,
            RowCount = 12,
            DurationMs = 7,
            Columns =
            [
                new NodeProfileColumn
                {
                    Name = "id", Type = "BIGINT", NullCount = 0, NullPct = 0, ApproxDistinct = 12, Min = "1", Max = "12",
                },
                new NodeProfileColumn
                {
                    Name = "status", Type = "VARCHAR", NullCount = 3, NullPct = 25, ApproxDistinct = 2, Min = "closed", Max = "open",
                    TopK = [new NodeProfileTopValue { Value = "open", Count = 8 }, new NodeProfileTopValue { Value = "closed", Count = 1 }],
                },
                new NodeProfileColumn
                {
                    Name = "email", Type = "VARCHAR", NullCount = 0, NullPct = 0, ApproxDistinct = 12,
                    Withheld = NodeProfileColumn.WithheldRedacted,
                },
            ],
        },
        [new ProfileHistoryPoint("run-1", "2026-01-01T00:00:00.000Z", "computed", 10, null)],
        new ProfileDelta(1.2, []));

    [Fact]
    public void The_table_shows_nulls_distinct_ranges_top_values_and_what_is_withheld()
    {
        var table = ProfileCommand.ToTable(Report());

        Assert.Contains("stg_orders in run run-2: full profile, computed, 12 rows, 7ms", table, StringComparison.Ordinal);
        Assert.Contains("id", table, StringComparison.Ordinal);
        Assert.Contains("1 .. 12", table, StringComparison.Ordinal);
        Assert.Contains("closed .. open  top: open (8), closed (1)", table, StringComparison.Ordinal);
        Assert.Contains("(redacted: values withheld)", table, StringComparison.Ordinal);
        Assert.Contains("run-1  2026-01-01T00:00:00.000Z  10 rows", table, StringComparison.Ordinal);
        Assert.Contains("rows vs the previous run: x1.2", table, StringComparison.Ordinal);
        Assert.DoesNotContain("counts_only", table, StringComparison.Ordinal);
    }

    [Fact]
    public void A_counts_only_report_says_why_it_shows_no_values()
    {
        Assert.Contains("this run has redacted columns", ProfileCommand.ToTable(Report(countsOnly: true)), StringComparison.Ordinal);
    }

    [Fact]
    public void Json_is_one_object_with_snake_case_report_fields()
    {
        var json = ProfileCommand.ToJson(Report());

        Assert.StartsWith("{\"run_id\":\"run-2\",\"node\":\"stg_orders\",\"recomputed\":false,\"profile\":{\"status\":\"computed\"", json,
            StringComparison.Ordinal);
        Assert.EndsWith("}", json, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", json, StringComparison.Ordinal);
    }

    [Fact]
    public async Task An_unknown_run_is_a_config_error_with_PZ0370()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-profile-cli", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "project.yml"), "name: t\nversion: \"1\"\n");
        var original = Console.Error;
        using var error = new StringWriter();
        Console.SetError(error);
        try
        {
            var exit = await ProfileCommand.ExecuteAsync("latest", "stg", 0, json: false, recompute: false, dir, CancellationToken.None);

            Assert.Equal(ExitCodes.ConfigError, exit);
            Assert.Contains("PZ0370", error.ToString(), StringComparison.Ordinal);
        }
        finally
        {
            Console.SetError(original);
            Directory.Delete(dir, recursive: true);
        }
    }
}
