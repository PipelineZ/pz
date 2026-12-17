using System.Globalization;
using Pz.Contracts;

namespace Pz.Engine.Artifacts;

/// <summary>Builds the <see cref="RunSummary"/> wire record from the engine's <see cref="PriorRun"/>.</summary>
public static class RunSummaries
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
