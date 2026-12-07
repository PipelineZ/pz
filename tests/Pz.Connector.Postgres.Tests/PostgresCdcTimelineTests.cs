using NpgsqlTypes;

namespace Pz.Connector.Postgres.Tests;

/// <summary>The timeline rules behind a Postgres CDC poll's fork check, without a server: history file parsing and
/// <see cref="PostgresCdc.TimelineConflict"/>.</summary>
public sealed class PostgresCdcTimelineTests
{
    private static NpgsqlLogSequenceNumber Lsn(ulong value) => (NpgsqlLogSequenceNumber)value;

    [Fact]
    public void A_history_file_parses_one_switch_per_ancestor_and_skips_blank_and_comment_lines()
    {
        var history = PostgresCdc.ParseTimelineHistory(
            "1\t0/194B850\tno recovery target specified\n\n# comment\n2\t0/2000000\tbefore 2026-12-07\n");

        Assert.Equal(
            [new PostgresCdc.TimelineSwitch(1, Lsn(0x194B850)), new PostgresCdc.TimelineSwitch(2, Lsn(0x2000000))],
            history);
        Assert.Equal(new CdcTimeline(3, Lsn(0x2000000)), PostgresCdc.CurrentTimeline(3, history));
        Assert.Equal(CdcTimeline.Initial, PostgresCdc.CurrentTimeline(1, []));
    }

    [Fact]
    public void An_unreadable_history_line_throws_so_the_poll_fails_closed()
    {
        Assert.Throws<FormatException>(() => PostgresCdc.ParseTimelineHistory("one\t0/194B850\treason\n"));
        Assert.Throws<FormatException>(() => PostgresCdc.ParseTimelineHistory("1\tnot-an-lsn\treason\n"));
    }

    // Timeline 1 ran to 0/1000, timeline 2 began there and ran to 0/2000, timeline 3 began there.
    private static readonly IReadOnlyList<PostgresCdc.TimelineSwitch> ThreeTimelines =
        [new(1, Lsn(0x1000)), new(2, Lsn(0x2000))];

    private const ulong System = 7461923880533426214;
    private static readonly CdcTimeline Tl2 = new(2, Lsn(0x1000));
    private static readonly CdcTimeline Tl3 = new(3, Lsn(0x2000));

    private static CdcOrigin On(CdcTimeline timeline) => new(System, timeline);

    private static string? Conflict(
        ulong position, CdcTimeline stored, CdcTimeline current, IReadOnlyList<PostgresCdc.TimelineSwitch> history) =>
        PostgresCdc.TimelineConflict(Lsn(position), On(stored), On(current), history);

    [Fact]
    public void The_same_timeline_and_beginning_is_no_conflict()
    {
        Assert.Null(Conflict(0x5000, Tl3, Tl3, ThreeTimelines));
        Assert.Null(Conflict(0x5000, CdcTimeline.Initial, CdcTimeline.Initial, []));
    }

    [Fact]
    public void A_position_on_an_ancestor_at_or_before_its_switch_point_resumes()
    {
        Assert.Null(Conflict(0x0800, CdcTimeline.Initial, Tl3, ThreeTimelines));
        Assert.Null(Conflict(0x1000, CdcTimeline.Initial, Tl3, ThreeTimelines));
        Assert.Null(Conflict(0x2000, Tl2, Tl3, ThreeTimelines));
    }

    [Fact]
    public void A_position_past_the_point_where_the_history_left_its_timeline_is_a_fork()
    {
        var reason = Conflict(0x1001, CdcTimeline.Initial, Tl3, ThreeTimelines);
        Assert.Contains("left timeline 1 at 0/1000, before the stored position 0/1001", reason, StringComparison.Ordinal);
        Assert.NotNull(Conflict(0x2500, Tl2, Tl3, ThreeTimelines));
    }

    [Fact]
    public void A_timeline_missing_from_the_history_is_a_conflict()
    {
        // A sibling branch (timeline 4 never led to 3), and a server back on timeline 1 after pg_upgrade.
        Assert.Contains("not in the history", Conflict(0x1500, new CdcTimeline(4, Lsn(0x1000)), Tl3, ThreeTimelines), StringComparison.Ordinal);
        Assert.Contains("not in the history", Conflict(0x1500, Tl2, CdcTimeline.Initial, []), StringComparison.Ordinal);
    }

    [Fact]
    public void A_same_numbered_timeline_with_another_beginning_is_another_history()
    {
        // The current timeline 3 began at 0/2000; a token read on a timeline 3 that began at 0/1800 is another lineage.
        Assert.Contains("another history with the same number", Conflict(0x1900, new CdcTimeline(3, Lsn(0x1800)), Tl3, ThreeTimelines), StringComparison.Ordinal);
        // The same for an ancestor: timeline 2 in this history began at 0/1000.
        Assert.Contains("another history with the same number", Conflict(0x1900, new CdcTimeline(2, Lsn(0x0900)), Tl3, ThreeTimelines), StringComparison.Ordinal);
    }

    [Fact]
    public void An_ancestor_whose_beginning_the_history_does_not_show_is_judged_by_its_switch_point()
    {
        // The history file starts at timeline 2 (timeline 1's file was missing when it was written).
        IReadOnlyList<PostgresCdc.TimelineSwitch> truncated = [new(2, Lsn(0x2000))];
        Assert.Null(Conflict(0x1800, new CdcTimeline(2, Lsn(0x0777)), Tl3, truncated));
        Assert.NotNull(Conflict(0x2100, new CdcTimeline(2, Lsn(0x0777)), Tl3, truncated));
    }

    [Fact]
    public void Another_cluster_is_a_conflict_even_on_the_same_timeline()
    {
        var reason = PostgresCdc.TimelineConflict(
            Lsn(0x0800), On(CdcTimeline.Initial), new CdcOrigin(System + 1, CdcTimeline.Initial), []);
        Assert.Contains("another cluster", reason, StringComparison.Ordinal);
    }

    [Fact]
    public void A_position_is_stamped_with_the_timeline_whose_wal_holds_it()
    {
        var server = On(Tl3);
        Assert.Equal(On(CdcTimeline.Initial), PostgresCdc.OriginOf(Lsn(0x0800), server, ThreeTimelines));
        // A switch point belongs to the timeline that ended there.
        Assert.Equal(On(CdcTimeline.Initial), PostgresCdc.OriginOf(Lsn(0x1000), server, ThreeTimelines));
        Assert.Equal(On(Tl2), PostgresCdc.OriginOf(Lsn(0x1001), server, ThreeTimelines));
        Assert.Equal(server, PostgresCdc.OriginOf(Lsn(0x2001), server, ThreeTimelines));
        Assert.Equal(On(CdcTimeline.Initial), PostgresCdc.OriginOf(Lsn(0x0800), On(CdcTimeline.Initial), []));
        // Before the first switch of a history that starts above timeline 1, the beginning is unknown.
        Assert.Null(PostgresCdc.OriginOf(Lsn(0x1800), server, [new(2, Lsn(0x2000))]));
    }

    [Fact]
    public void A_position_stamped_before_a_failover_still_resumes_after_a_failback_to_its_branch()
    {
        // Timeline 1 to 2 at 0/1000 (failover), then the old branch is promoted again: timeline 3 from 1 at 0/1200.
        IReadOnlyList<PostgresCdc.TimelineSwitch> failback = [new(1, Lsn(0x1200))];
        var stamped = PostgresCdc.OriginOf(Lsn(0x0800), On(Tl2), [new(1, Lsn(0x1000))]);
        Assert.Equal(On(CdcTimeline.Initial), stamped);
        Assert.Null(PostgresCdc.TimelineConflict(Lsn(0x0800), stamped!.Value, On(new CdcTimeline(3, Lsn(0x1200))), failback));
    }
}
