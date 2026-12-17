using System.Globalization;

namespace Pz.Engine.Artifacts;

/// <summary>One run's headline facts, as <c>pz runs</c> and the MCP <c>pz_runs</c> tool report them.
/// <see cref="Command"/> is "run" when the results carry no command (every run, and every file older pz wrote),
/// else the recorded verb ("test"); null when the store cannot tell. The times are the UTC ISO-8601 strings the
/// store persisted.</summary>
public sealed record RunSummary(string RunId, string? Command, string Status, string? StartedAtIso,
    string? FinishedAtIso, long? DurationMs, int Succeeded, int Failed, int Skipped, int Reused, int CarriedForward)
{
    public static RunSummary From(PriorRun run)
    {
        long? durationMs = null;
        if (run.StartedAtIso is not null && run.FinishedAtIso is not null &&
            DateTimeOffset.TryParse(run.StartedAtIso, CultureInfo.InvariantCulture, DateTimeStyles.None, out var started) &&
            DateTimeOffset.TryParse(run.FinishedAtIso, CultureInfo.InvariantCulture, DateTimeStyles.None, out var finished))
        {
            durationMs = Math.Max(0, (long)(finished - started).TotalMilliseconds);
        }

        return new RunSummary(run.RunId, run.DisplayCommand, run.Status, run.StartedAtIso, run.FinishedAtIso,
            durationMs,
            run.Nodes.Count(node => node.Status == "success"),
            run.Nodes.Count(node => node.Status == "failed"),
            run.Nodes.Count(node => node.Status == "skipped"),
            run.Nodes.Count(node => node.Provenance == "reused"),
            run.Nodes.Count(node => node.Provenance == "carried_forward"));
    }
}
