using Pz.Contracts;
using System.Text.RegularExpressions;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Preview;

/// <summary><c>pz preview --run</c>/<c>--run-dir</c>: a sample of one node as a finished run left it, read
/// from the run directory alone (its <c>staging.duckdb</c> and the preview index inside it). Every way the
/// data can be missing is one PZ0537 that points at <c>--fresh</c>.</summary>
public static partial class PreviewRunReader
{
    [GeneratedRegex("^staging\\.[A-Za-z0-9_]+$")]
    private static partial Regex PlainRelation();

    /// <summary>The real path of a file system path: absolute, `..` resolved, every symlink along it followed.</summary>
    public static string RealPath(string path)
    {
        var full = Path.GetFullPath(path);
        var root = Path.GetPathRoot(full) ?? "";
        var real = root;
        foreach (var segment in full[root.Length..].Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries))
        {
            real = Path.Combine(real, segment);
            try
            {
                if (new DirectoryInfo(real).ResolveLinkTarget(returnFinalTarget: true) is { } target)
                {
                    real = RealPath(target.FullName);
                }
            }
            catch (IOException)
            {
                // A link that cannot be followed stays as written: no project is found through it.
            }
        }

        return real;
    }

    private const string FreshHint = "preview it fresh with `pz preview <node> --fresh`";

    public static async Task<PreviewResult> ReadAsync(string runDir, string? runId, string node, int limit,
        CancellationToken ct, ActorKind actor = ActorKind.Human, IReadOnlyList<string>? hide = null,
        IReadOnlyCollection<string>? currentMarks = null)
    {
        // One real path for the lock and the DuckDB open: symlinks followed, `..` gone.
        runDir = RealPath(runDir);
        if (!Directory.Exists(runDir))
        {
            throw Unavailable($"run directory '{runDir}' does not exist");
        }

        var staging = Path.Combine(runDir, "staging.duckdb");
        if (!File.Exists(staging))
        {
            throw Unavailable($"run directory '{runDir}' has no staging.duckdb (it was cleaned)");
        }

        // Held for the whole read: retention cannot delete the file under us, and a run still writing
        // it is refused at once instead of blocking on DuckDB's own file lock.
        using var held = RunDirLock.TryAcquire(runDir)
            ?? throw Unavailable($"the run in '{runDir}' is still in progress");

        DuckSession duck;
        try
        {
            duck = DuckSession.OpenReadOnly(staging);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw Unavailable($"the run in '{runDir}' is still in progress or its staging.duckdb cannot be opened");
        }

        await using (duck)
        {
            var lookup = await PreviewIndex.LookupAsync(duck, node, ct).ConfigureAwait(false);
            // A run written before labels indexed only internal names: `raw.orders` still finds src_raw__orders.
            if (lookup is { IndexPresent: true, Target: null, ExcludedKind: null }
                && node.IndexOf('.', StringComparison.Ordinal) is var dot and > 0 && dot < node.Length - 1)
            {
                var staged = await PreviewIndex.LookupAsync(
                    duck, Pz.Core.Dag.StagingName.ForSourceLoad(node[..dot], node[(dot + 1)..]), ct).ConfigureAwait(false);
                if (staged.Target is not null)
                {
                    lookup = staged;
                }
            }
            if (!lookup.IndexPresent)
            {
                throw Unavailable($"the run in '{runDir}' was written by an older pz, which kept no preview index");
            }

            if (lookup.ExcludedKind is { } kind)
            {
                throw new PzValidationException([new PzError(PzErrorCode.PreviewNodeNotPreviewable,
                    $"'{node}' is {Describe(kind)}, which has no rows of its own to preview.", null, null,
                    kind == "ephemeral"
                        ? "preview it with `pz preview <node> --fresh`"
                        : "preview the pipeline that feeds it")]);
            }

            if (lookup.Target is not { } target)
            {
                throw new PzValidationException([new PzError(PzErrorCode.SelectorNoMatch,
                    $"no node named '{node}' in the run in '{runDir}'.", null, null,
                    "pick a node name from `pz ls`")]);
            }

            // The index is data read from the run file, which may come from elsewhere: only a plain
            // staging identifier is used, and it is quoted, never spliced in as written.
            if (!PlainRelation().IsMatch(target.Relation))
            {
                throw Unavailable($"the index entry for '{node}' is not a staging relation");
            }

            var relation = $"staging.\"{target.Relation["staging.".Length..]}\"";
            if (!await RelationExistsAsync(duck, target.Relation, ct).ConfigureAwait(false))
            {
                throw Unavailable($"'{node}' did not run, or failed, in the run in '{runDir}'");
            }

            try
            {
                // A hide rule is judged against every name of the relation (internal, canonical, each label) plus the
                // name the caller typed: whichever name a rule was written against, the column stays hidden.
                // Masked by every column the run marked on any node (a marked column can pass through this one
                // unmarked) and by what the project marks now.
                var runMarks = await PreviewIndex.RunMarksAsync(duck, actor, ct).ConfigureAwait(false);
                var (columns, rows) = await PreviewSampler
                    .SampleAsync(duck, relation, [.. target.MaskedFor(actor), .. runMarks, .. currentMarks ?? []], limit, ct, hide, [.. target.PolicyNames, node])
                    .ConfigureAwait(false);
                var total = await duck.ScalarAsync<long>($"select count(*) from {relation}", ct)
                    .ConfigureAwait(false);
                return new PreviewResult(node, "run", runId, columns, rows, total, limit, Sliced: false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A view whose SQL needs something this session lacks (an extension, a dropped table).
                throw Unavailable($"'{node}' could not be read back from the run in '{runDir}'");
            }
        }
    }

    private static async Task<bool> RelationExistsAsync(IDuckSession duck, string relation, CancellationToken ct)
    {
        var name = PzMeta.Escape(relation["staging.".Length..]);
        var count = await duck.ScalarAsync<long>(
            "select count(*) from (select table_name as n, schema_name as s, database_name as d from duckdb_tables() " +
            "union all select view_name, schema_name, database_name from duckdb_views()) " +
            $"where d = current_database() and s = 'staging' and n = '{name}'", ct).ConfigureAwait(false);
        return count > 0;
    }

    private static string Describe(string kind) => kind switch
    {
        "check" => "a check",
        "sink_write" => "a sink",
        _ => "an ephemeral pipeline",
    };

    private static PzValidationException Unavailable(string why) =>
        new([new PzError(PzErrorCode.PreviewUnavailable, $"{why}; nothing to preview from this run.", null, null,
            FreshHint)]);
}
