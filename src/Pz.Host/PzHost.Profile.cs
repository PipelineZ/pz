using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Engine.Artifacts;
using Pz.Engine.Profiling;

namespace Pz.Host;

/// <summary>What <see cref="PzHost.ReadProfileAsync"/> is asked: <see cref="Run"/> is a run id or <c>latest</c>;
/// <see cref="Column"/> narrows the profile to one column; <see cref="History"/> is how many earlier runs' profiles of
/// the node to list; <see cref="RunDir"/> is where <see cref="Recompute"/> finds the run's retained staging;
/// <see cref="CountsOnlyWhenRedacted"/> removes every cell value when any profile in the run withheld a column.
/// <see cref="Policy"/>'s <c>hide_columns</c> and <see cref="Withhold"/> (for an AI actor, the project's
/// <c>pii: true</c> columns) withhold those columns' cell values, as every preview masks them.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ProfileQuery(string Run, string Node, string? Column = null, int History = 0,
    bool Recompute = false, string? RunDir = null, bool CountsOnlyWhenRedacted = false)
{
    public Pz.Host.Policy.PolicyScope? Policy { get; init; }

    public IReadOnlyCollection<string>? Withhold { get; init; }

    /// <summary>Removes every cell value: the caller could not work out which columns to withhold.</summary>
    public bool CountsOnly { get; init; }

    /// <summary>Also withhold what the project marked when the run recorded the profile, for this actor:
    /// <see cref="NodeProfile.Marked"/> for an AI actor, <see cref="NodeProfile.MarkedRedacted"/> for a human. A
    /// profile that recorded none (written before pz 0.30.0) or a recomputed one is answered with counts only. Null
    /// skips this.</summary>
    public Pz.Engine.Preview.ActorKind? RecordedMarksFor { get; init; }

    /// <summary>The nodes (names and labels) of the project as it compiles now, or null to skip the check. A node the
    /// run recorded that is no longer in it is answered with counts only: its current marks are unknown.</summary>
    public IReadOnlyCollection<string>? CurrentNodes { get; init; }

    /// <summary>The one way a reader asks for a profile (the CLI's <c>pz profile</c> and MCP's <c>pz_profile</c> both
    /// use it, so their masking cannot drift): masked for <paramref name="actor"/> by the policy, by what the project
    /// marks now (<paramref name="currentMarks"/>, null when it does not compile: counts only) and by what the run
    /// recorded; a node no longer in <paramref name="currentNodes"/> is counts only; an AI actor gets counts only
    /// while the project marks any column now, the run marked any, or the policy hides any: a renamed copy of a marked
    /// column carries no mark.</summary>
    public static ProfileQuery For(string run, string node, string? column, int history,
        Pz.Engine.Preview.ActorKind actor, Pz.Host.Policy.PolicyScope? policy,
        IReadOnlyCollection<string>? currentMarks, IReadOnlyCollection<string>? currentNodes,
        bool recompute = false, string? runDir = null) =>
        new(run, node, column, history, recompute, runDir,
            CountsOnlyWhenRedacted: actor == Pz.Engine.Preview.ActorKind.Ai)
        {
            Policy = policy,
            Withhold = currentMarks,
            CountsOnly = currentMarks is null,
            RecordedMarksFor = actor,
            CurrentNodes = currentNodes,
        };
}

public sealed partial class PzHost
{
    /// <summary>The recorded data profile of one node in a run (<c>pz profile</c>, <c>pz_profile</c>): read from
    /// <c>run_results</c> alone, with no DuckDB, unless <see cref="ProfileQuery.Recompute"/> asks for a fresh full
    /// profile of the run's retained staging. A missing run, node or profile, or a column the profile does not
    /// carry, is PZ0370.</summary>
    public async Task<HostResult<ProfileReport>> ReadProfileAsync(
        IRunArtifactStore store, ProfileQuery query, CancellationToken ct)
    {
        try
        {
            var runs = store.ReadAllNewestFirst().ToList();
            var index = query.Run == "latest" ? 0 : runs.FindIndex(r => r.RunId == query.Run);
            if (index < 0 || index >= runs.Count)
            {
                return Refused($"no run '{query.Run}' in the run history", "list runs with `pz runs`");
            }

            var run = runs[index];
            var node = Pz.Core.Dag.NodeLabels.FindRecorded(run.Nodes, query.Node, n => n.Name, n => n.Label);
            if (node is null)
            {
                return Refused($"run '{run.RunId}' has no node named '{query.Node}'", "pick a node name from `pz ls`");
            }

            var recomputed = query.Recompute;
            var profile = node.Profile;
            if (recomputed)
            {
                if (query.RunDir is null)
                {
                    return Refused("--recompute needs the run's directory, which this state backend does not keep",
                        "read the recorded profile without --recompute");
                }

                profile = await ProfileRecompute.RunAsync(query.RunDir, node.Name, ct).ConfigureAwait(false);
            }

            if (profile is null)
            {
                return Refused($"node '{query.Node}' has no recorded profile in run '{run.RunId}'",
                    "declare `profile: true` (or `profile: full`) on the node, or set profile.default in project.yml, " +
                    "then run again; or recompute from the retained staging with --recompute");
            }

            // Stored data is masked by the union of what was marked then and what is marked now; unknown is counts only.
            var recorded = recomputed ? null
                : query.RecordedMarksFor == Pz.Engine.Preview.ActorKind.Ai ? profile.Marked
                : query.RecordedMarksFor == Pz.Engine.Preview.ActorKind.Human ? profile.MarkedRedacted
                : null;
            var unknown = (query.RecordedMarksFor is not null && recorded is null)
                || (query.CurrentNodes is { } current
                    && !current.Contains(node.Name, StringComparer.Ordinal)
                    && !(node.Label is { } recordedLabel && current.Contains(recordedLabel, StringComparer.Ordinal)));
            // An AI actor reads no cell value at all while anything is marked or hidden: a renamed copy of a marked
            // column carries no mark and no withheld flag, so nothing finer is safe (the pz_staging_query rule).
            var aiWhileMasking = query.RecordedMarksFor == Pz.Engine.Preview.ActorKind.Ai
                && (query.Withhold is { Count: > 0 }
                    || run.Nodes.Any(n => n.Profile?.Marked is { Count: > 0 })
                    || Pz.Host.Policy.PolicyData.Hidden(query.Policy) is not null);
            var countsOnly = query.CountsOnly || unknown || aiWhileMasking || (query.CountsOnlyWhenRedacted
                && run.Nodes.Any(n => n.Profile is { } p && p.Columns.Any(c => c.Withheld is not null)));
            if (countsOnly)
            {
                profile = profile.WithoutCellValues();
            }

            var hidden = Pz.Host.Policy.PolicyData.Hidden(query.Policy);
            IReadOnlyCollection<string> withhold = [.. query.Withhold ?? [], .. recorded ?? []];
            if (hidden is not null || withhold.Count > 0)
            {
                profile = profile with
                {
                    Columns = [.. profile.Columns.Select(c =>
                        withhold.Contains(c.Name, StringComparer.OrdinalIgnoreCase)
                        || (hidden is not null && Pz.Engine.Preview.ColumnHiding.IsHidden(hidden, [node.Name, node.Label], c.Name))
                            ? c with { Min = null, Max = null, P50 = null, Mean = null, TopK = null, Withheld = NodeProfileColumn.WithheldRedacted }
                            : c)],
                };
            }

            var earlier = runs.Skip(index + 1)
                .Select(r => (Run: r, Profile: r.Nodes.FirstOrDefault(n => n.Id == node.Id || n.Name == node.Name)?.Profile))
                .Where(x => x.Profile is not null)
                .ToList();
            var delta = earlier.Count > 0 && !recomputed ? ProfileDelta.Compare(earlier[0].Profile, profile) : null;

            if (query.Column is { } column)
            {
                var narrowed = profile.Columns
                    .Where(c => string.Equals(c.Name, column, StringComparison.OrdinalIgnoreCase)).ToList();
                if (narrowed.Count == 0)
                {
                    return Refused($"the profile of '{query.Node}' has no column '{column}'",
                        $"profiled columns: {string.Join(", ", profile.Columns.Select(c => c.Name))}");
                }

                profile = profile with { Columns = narrowed };
                delta = delta is null
                    ? null
                    : delta with { NullShifts = [.. delta.NullShifts.Where(s => s.Column == narrowed[0].Name)] };
            }

            var history = earlier.Take(Math.Max(0, query.History))
                .Select(x => new ProfileHistoryPoint(x.Run.RunId, x.Run.StartedAtIso, x.Profile!.Status, x.Profile.RowCount,
                    query.Column is null
                        ? null
                        : x.Profile.Columns.FirstOrDefault(c => string.Equals(c.Name, query.Column, StringComparison.OrdinalIgnoreCase))
                            is { } c ? c.NullPct : null))
                .ToList();

            return new HostResult<ProfileReport>(
                new ProfileReport(run.RunId, query.Node, query.Column is null ? null : profile.Columns[0].Name, recomputed,
                    countsOnly, profile, history, delta), [], []);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<ProfileReport>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal);
        }
        catch (PzConfigException ex)
        {
            return new HostResult<ProfileReport>(null, [DiagnosticMapper.From(ex.Error)], []);
        }
    }

    /// <summary>What a reader of stored profiles needs to know about the project as it is now: every column any
    /// compiled node marks for <paramref name="actor"/>, and every node's name and label. Both null when the project
    /// does not compile, so the reader answers with counts only.</summary>
    public async Task<(IReadOnlyList<string>? Marks, IReadOnlyList<string>? Nodes)> CurrentMarksAsync(
        string projectDir, Pz.Engine.Preview.ActorKind actor)
    {
        try
        {
            var opened = Open(projectDir);
            if (opened.Value is not { } session)
            {
                return (null, null);
            }

            await using (session.ConfigureAwait(false))
            {
                var compiled = session.Compile();
                if (compiled.Value is not { } project)
                {
                    return (null, null);
                }

                return (
                    Pz.Engine.Preview.ProjectMarks.Of(project.Project, project.Dag).For(actor),
                    [.. project.Dag.Nodes.SelectMany(n => n.Label is { } label ? new[] { n.Name, label } : [n.Name])]);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return (null, null);
        }
    }

    private static HostResult<ProfileReport> Refused(string why, string hint) =>
        new(null, [DiagnosticMapper.From(new PzError(PzErrorCode.ProfileUnavailable, $"profile: {why}.", null, null, hint))], []);
}
