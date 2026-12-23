using Pz.Contracts;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>A check's failure message quotes cell values: the agent gets the measured counts instead while the project
/// marks or hides anything, or the run recorded that it did.</summary>
public class AgentCheckMessageTests
{
    private const string Message = "max(updated_at)=2026-07-20 09:14:00, max_age=24h";

    private static readonly CheckObserved Fresh = new()
    {
        Metric = CheckObserved.MetricAgeSeconds, Value = 183960, Unit = CheckObserved.UnitSeconds, Rows = 4,
        Bound = new FactBound { Max = 86400 }, Passed = false, Latest = "2026-07-20T09:14:00.000000Z",
    };

    [Fact]
    public void The_message_is_kept_while_the_agent_may_read_cell_values()
    {
        Assert.Equal(Message, ExecutionTools.AgentMessage("Check", Message, Fresh, cellValues: true));
    }

    [Fact]
    public void A_checks_message_becomes_counts_when_the_project_masks_anything()
    {
        var now = ExecutionTools.AgentMessage("Check", Message, Fresh, cellValues: false);
        var then = ExecutionTools.AgentMessage("Check", Message, Fresh with { Masked = true }, cellValues: true);

        foreach (var text in new[] { now, then })
        {
            Assert.DoesNotContain("2026-07-20", text, StringComparison.Ordinal);
            Assert.Contains("check failed: age_seconds=withheld seconds of 4 rows, bound max 86400", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void A_count_check_keeps_its_count_and_other_nodes_keep_their_message()
    {
        var nulls = new CheckObserved
        {
            Metric = CheckObserved.MetricNullRows, Value = 2, Unit = CheckObserved.UnitRows, Rows = 9,
            Bound = new FactBound { Max = 0 }, Passed = false,
        };

        Assert.Contains("null_rows=2 rows of 9 rows", ExecutionTools.AgentMessage("Check", "email=a@x.com", nulls, false),
            StringComparison.Ordinal);
        Assert.Equal("boom", ExecutionTools.AgentMessage("Pipeline", "boom", null, false));
        Assert.DoesNotContain("a@x.com", ExecutionTools.AgentMessage("Check", "email=a@x.com", null, false),
            StringComparison.Ordinal);
    }
}
