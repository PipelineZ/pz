using Pz.Contracts;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Preview;

namespace Pz.Engine.Profiling;

/// <summary><c>pz profile --recompute</c>: a full profile of one node as a finished run left it, computed from the run
/// directory's retained <c>staging.duckdb</c> alone. Opt-in because it scans the table again. The columns marked
/// <c>redact: true</c> come from the run's preview index, so a recomputed profile withholds exactly what the run's own
/// would have. Every way the data can be missing is one PZ0537.</summary>
public static class ProfileRecompute
{
    public static async Task<NodeProfile> RunAsync(string runDir, string node, CancellationToken ct)
    {
        var staging = Path.Combine(runDir, "staging.duckdb");
        if (!Directory.Exists(runDir) || !File.Exists(staging))
        {
            throw Unavailable(node, $"run directory '{runDir}' has no staging.duckdb (it was cleaned, or the run is kept elsewhere)");
        }

        using var held = RunDirLock.TryAcquire(runDir)
            ?? throw Unavailable(node, $"the run in '{runDir}' is still in progress");

        DuckSession duck;
        try
        {
            duck = DuckSession.OpenReadOnly(staging);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw Unavailable(node, $"the run in '{runDir}' is still in progress or its staging.duckdb cannot be opened");
        }

        await using (duck)
        {
            var lookup = await PreviewIndex.LookupAsync(duck, node, ct).ConfigureAwait(false);
            if (!lookup.IndexPresent || lookup.Target is not { } target)
            {
                throw Unavailable(node, lookup.IndexPresent
                    ? $"'{node}' has no table in the run (it is a check, a sink, an ephemeral pipeline or unknown)"
                    : "the run was written by an older pz, which kept no preview index");
            }

            var name = target.Relation["staging.".Length..].Replace("\"", "\"\"", StringComparison.Ordinal);
            var relation = $"staging.\"{name}\"";
            var exists = await duck.ScalarAsync<long>(
                $"select count(*) from duckdb_tables() where schema_name = 'staging' and table_name = '{PzMeta.Escape(name)}'",
                ct).ConfigureAwait(false);
            if (exists == 0)
            {
                throw Unavailable(node, $"'{node}' did not run, failed, or is a view in the run in '{runDir}'");
            }

            var started = System.Diagnostics.Stopwatch.StartNew();
            var profile = await new DuckProfileRunner().RunAsync(
                new ProfileRequest(duck, relation, ProfileSpec.Of(ProfileMode.Full), new ProfileSettings(),
                    target.RedactedColumns), ct).ConfigureAwait(false);
            return profile with { DurationMs = (long)started.Elapsed.TotalMilliseconds };
        }
    }

    private static PzValidationException Unavailable(string node, string why) =>
        new([new PzError(PzErrorCode.PreviewUnavailable, $"cannot recompute the profile of '{node}': {why}.", null, null,
            "read the recorded profile without --recompute, or run again with profile: full on the node")]);
}
