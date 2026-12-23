using Pz.Contracts;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Diagnostics.Events;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;

namespace Pz.Host.Tests;

/// <summary><see cref="PzHost.ReadProfileAsync"/>: what <c>pz profile</c> and <c>pz_profile</c> read out of the run history.</summary>
public sealed class ProfileReadTests
{
    private sealed class FakeStore(params PriorRun[] newestFirst) : IRunArtifactStore
    {
        public void WriteSnapshot(string runId, string startedAtIso, IReadOnlyList<NodeResult> completed, string status,
            long? eventsDropped = null, RunPhasesPayload? phases = null, IReadOnlyList<LoadedExtension>? extensions = null,
            string? command = null) => throw new NotSupportedException();

        public PriorRun? ReadLatest() => newestFirst.FirstOrDefault();
        public IEnumerable<PriorRun> ReadAllNewestFirst() => newestFirst;
        public IReadOnlyList<RunCandidate> ListCandidates() => [];
        public void Delete(string runId) { }
    }

    private static NodeProfileColumn Column(string name, long nulls, double pct, string? min = "a") => new()
    {
        Name = name, Type = "VARCHAR", NullCount = nulls, NullPct = pct, Min = min, Max = min, ApproxDistinct = 3,
    };

    private static PriorRun Run(string id, string started, long rows, params NodeProfileColumn[] columns) =>
        new(id, "success",
            [new PriorNode("n1", "stg", "success", "Pipeline", rows, Profile: new NodeProfile
            {
                Mode = NodeProfile.ModeFull, RowCount = rows, Columns = columns, DurationMs = 5,
            }),
            new PriorNode("n2", "plain", "success", "Pipeline", rows)],
            started);

    private static readonly PriorRun Newest = Run("r3", "2026-01-03T00:00:00.000Z", 200, Column("email", 20, 10), Column("city", 0, 0));
    private static readonly PriorRun Middle = Run("r2", "2026-01-02T00:00:00.000Z", 100, Column("email", 1, 1), Column("city", 0, 0));
    private static readonly PriorRun Oldest = Run("r1", "2026-01-01T00:00:00.000Z", 90, Column("email", 0, 0));

    private static Task<HostResult<ProfileReport>> Read(ProfileQuery query, params PriorRun[] runs) =>
        new PzHost().ReadProfileAsync(new FakeStore(runs), query, CancellationToken.None);

    [Fact]
    public async Task Pii_and_policy_hidden_columns_keep_counts_but_lose_their_values()
    {
        var hide = new Pz.Host.Policy.PolicyScope(null, "dev", Pz.Core.Policy.PolicyActor.Agent,
            new Pz.Core.Policy.PolicyRules(null, null, null, [], ["STG.City"], Pz.Core.Policy.PolicyBudgets.None));

        var report = (await Read(new ProfileQuery("latest", "stg") { Withhold = ["Email"], Policy = hide }, Newest)).Value!;

        Assert.All(report.Profile.Columns, c =>
        {
            Assert.Equal(NodeProfileColumn.WithheldRedacted, c.Withheld);
            Assert.Null(c.Min);
        });
        Assert.Equal(20, report.Profile.Columns.Single(c => c.Name == "email").NullCount);
    }

    private static PriorRun Recorded(IReadOnlyList<string>? marked, IReadOnlyList<string>? markedRedacted) =>
        new("r9", "success",
            [new PriorNode("n1", "stg", "success", "Pipeline", 5, Profile: new NodeProfile
            {
                Mode = NodeProfile.ModeFull, RowCount = 5, Columns = [Column("email", 0, 0), Column("city", 0, 0)], DurationMs = 5,
                Marked = marked, MarkedRedacted = markedRedacted,
            })],
            "2026-01-09T00:00:00.000Z");

    [Theory]
    [InlineData(Pz.Engine.Preview.ActorKind.Human)]
    [InlineData(Pz.Engine.Preview.ActorKind.Ai)]
    public async Task What_was_marked_when_the_run_compiled_stays_withheld_though_nothing_is_marked_now(Pz.Engine.Preview.ActorKind actor)
    {
        var run = Recorded(marked: ["EMAIL", "city"], markedRedacted: ["email"]);

        var report = (await Read(new ProfileQuery("latest", "stg") { RecordedMarksFor = actor, Withhold = [] }, run)).Value!;

        // A human is shown pii and the unmarked columns; an AI actor gets counts only while the run marked anything.
        Assert.Equal(actor == Pz.Engine.Preview.ActorKind.Ai, report.CountsOnly);
        Assert.Null(report.Profile.Columns.Single(c => c.Name == "email").Min);
        Assert.Equal(actor == Pz.Engine.Preview.ActorKind.Human, report.Profile.Columns.Single(c => c.Name == "city").Min is not null);
    }

    [Theory]
    [InlineData(Pz.Engine.Preview.ActorKind.Human)]
    [InlineData(Pz.Engine.Preview.ActorKind.Ai)]
    public async Task A_profile_that_recorded_no_marks_or_a_node_gone_from_the_project_is_counts_only(Pz.Engine.Preview.ActorKind actor)
    {
        var old = (await Read(new ProfileQuery("latest", "stg") { RecordedMarksFor = actor }, Recorded(null, null))).Value!;
        var gone = (await Read(new ProfileQuery("latest", "stg") { RecordedMarksFor = actor, CurrentNodes = ["other"] },
            Recorded(["email"], ["email"]))).Value!;

        Assert.True(old.CountsOnly);
        Assert.True(gone.CountsOnly);
        Assert.All(old.Profile.Columns.Concat(gone.Profile.Columns), c => Assert.Null(c.Min));
    }

    [Fact]
    public async Task Latest_is_the_newest_run_with_history_and_the_change_against_the_run_before()
    {
        var result = await Read(new ProfileQuery("latest", "stg", History: 5), Newest, Middle, Oldest);

        var report = result.Value!;
        Assert.Equal("r3", report.RunId);
        Assert.Equal(["r2", "r1"], report.History.Select(h => h.RunId));
        Assert.Equal(200, report.Profile.RowCount);
        Assert.Equal(2.0, report.Delta!.RowCountRatio);
        Assert.Equal(["email"], report.Delta.NullShifts.Where(s => s.Shift > 0).Select(s => s.Column));
        Assert.False(report.Recomputed);
    }

    [Fact]
    public async Task A_named_run_and_a_column_narrow_the_answer_and_history_carries_that_columns_null_percentage()
    {
        var report = (await Read(new ProfileQuery("r2", "stg", "EMAIL", History: 1), Newest, Middle, Oldest)).Value!;

        Assert.Equal("r2", report.RunId);
        Assert.Equal("email", report.Column);
        Assert.Equal("email", Assert.Single(report.Profile.Columns).Name);
        Assert.Equal(0.0, Assert.Single(report.History).NullPct);
        Assert.Equal("r1", report.History[0].RunId);
    }

    [Fact]
    public async Task A_run_with_withheld_columns_is_counts_only_when_the_caller_asks()
    {
        var redacted = Run("r1", "2026-01-01T00:00:00.000Z", 10,
            Column("email", 0, 0) with { Withheld = NodeProfileColumn.WithheldRedacted, Min = null, Max = null }, Column("city", 0, 0));

        var plain = (await Read(new ProfileQuery("latest", "stg"), redacted)).Value!;
        var counts = (await Read(new ProfileQuery("latest", "stg", CountsOnlyWhenRedacted: true), redacted)).Value!;

        Assert.False(plain.CountsOnly);
        Assert.Equal("a", plain.Profile.Columns[1].Min);
        Assert.True(counts.CountsOnly);
        Assert.All(counts.Profile.Columns, c =>
        {
            Assert.Null(c.Min);
            Assert.Null(c.Max);
        });
        Assert.Equal(3, counts.Profile.Columns[1].ApproxDistinct);
    }

    [Theory]
    [InlineData("missing-run", "stg", null)]
    [InlineData("latest", "no_such_node", null)]
    [InlineData("latest", "plain", null)]
    [InlineData("latest", "stg", "no_such_column")]
    public async Task Whatever_is_missing_is_PZ0370_with_a_next_step(string run, string node, string? column)
    {
        var result = await Read(new ProfileQuery(run, node, column), Newest);

        Assert.False(result.Ok);
        var error = Assert.Single(result.Errors);
        Assert.Equal(PzErrorCode.ProfileUnavailable, error.Code);
        Assert.False(string.IsNullOrEmpty(error.Hint));
    }

    [Fact]
    public async Task Recompute_without_a_run_directory_is_refused()
    {
        var result = await Read(new ProfileQuery("latest", "stg", Recompute: true), Newest);

        Assert.Equal(PzErrorCode.ProfileUnavailable, Assert.Single(result.Errors).Code);
    }

    [Fact]
    public async Task Recompute_of_a_cleaned_run_is_PZ0537()
    {
        var result = await Read(new ProfileQuery("latest", "stg", Recompute: true,
            RunDir: Path.Combine(Path.GetTempPath(), "pz-no-such-run-" + Guid.NewGuid().ToString("N"))), Newest);

        Assert.Equal(PzErrorCode.PreviewUnavailable, Assert.Single(result.Errors).Code);
    }
}
