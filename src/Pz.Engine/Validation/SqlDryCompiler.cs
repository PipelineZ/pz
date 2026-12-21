using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Validation;

public sealed record DryCompileResult(
    IReadOnlyList<PzError> Errors,            // PZ0401 per failing pipeline
    IReadOnlyList<string> SkippedPipelines,   // unavailable transitive inputs
    IReadOnlyList<string> UndeclaredDatasets, // "source.dataset" without columns:
    IReadOnlyList<PzWarning> Warnings)        // PZ0403 per redact mark missing from a pipeline's output
{
    /// <summary>The columns each dry-materialized node binds to (a source load from its declared contract, a
    /// pipeline from its SQL), filled only when the run asked for them. A node absent here was skipped, failed
    /// or has no contract.</summary>
    public IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>> OutputSchemas { get; init; } =
        new Dictionary<NodeId, IReadOnlyList<BoundColumn>>();
}

/// <summary>A column of a bound relation: its DuckDB type name as <c>describe</c> reports it. <paramref name="Nullable"/>
/// is set only when known (never from DuckDB's own flag, which says yes for every contract-derived table).</summary>
public sealed record BoundColumn(string Name, string DuckDbType, bool? Nullable = null);

/// <summary>
/// Tier 4: EXPLAIN-by-materialization against contract-derived empty tables in a
/// throwaway in-memory DuckDB session (nothing is written to disk, and it never touches <c>.pz/target</c>
/// or any real run's staging database).
/// Walks <see cref="CompiledDag.Nodes"/>, which <see cref="Pz.Core.Dag.DagCompiler"/> already produces in
/// topological order: a <see cref="NodeKind.SourceLoad"/> with a declared non-empty <c>columns:</c>
/// contract gets an empty table built from the contract's DDL types and becomes "available"; one without
/// a contract is recorded as undeclared and stays unavailable (never an error -- v0 does no schema
/// inference, so this is expected for some datasets). A <see cref="NodeKind.Pipeline"/> whose every
/// dependency is available gets dry-materialized (`limit 0`, `create view` for view materializations) --
/// success marks it available for downstream pipelines, a genuine SQL/binder failure is recorded as one
/// PZ0401 naming the pipeline's file and marks it unavailable; a pipeline with any unavailable dependency
/// (whether from an undeclared source or an upstream dry-compile failure) is recorded as skipped, never
/// errored, since dry-compile cannot say anything meaningful about SQL over a schema it doesn't know.
/// Check and SinkWrite nodes are not dry-compiled.
/// </summary>
public static class SqlDryCompiler
{
    /// <summary><paramref name="extensions"/> is project.yml's <c>extensions:</c>, loaded before any
    /// pipeline is dry-compiled so their functions bind; if any fails to load, those errors are the whole
    /// result -- every pipeline calling them would only repeat the failure as an unknown function.
    /// <paramref name="lockDown"/> is for SQL nobody has saved (an editor's overlay): once the extensions are loaded,
    /// the session loses every external access (files, URLs, more extensions) and its configuration is locked, so
    /// the dry compile cannot read or write anything whatever the SQL says. A pipeline that reads a file or URL itself
    /// is then skipped, not an error.</summary>
    public static async Task<DryCompileResult> RunAsync(CompiledDag dag, IReadOnlyList<string> extensions,
        CancellationToken ct, bool bindSchemas = false, bool lockDown = false)
    {
        var schemas = new Dictionary<NodeId, IReadOnlyList<BoundColumn>>();
        var errors = new List<PzError>();
        var skipped = new List<string>();
        var undeclared = new List<string>();
        var warnings = new List<PzWarning>();

        // Nodes available to downstream pipelines: a SourceLoad with a declared contract, or a
        // Pipeline that dry-materialized without error. Keyed by NodeId so it lines up directly with
        // DagNode.DependsOn without any name-based re-derivation.
        var available = new HashSet<NodeId>();

        await using (var duck = DuckSession.Open(":memory:"))
        {
            // Locked down (unsaved SQL): nothing is downloaded, only extensions already installed load.
            if (lockDown)
            {
                await duck.ExecuteAsync("set autoinstall_known_extensions = false", ct).ConfigureAwait(false);
            }

            var loaded = await DuckExtensions.LoadAsync(duck, extensions, ct, install: !lockDown).ConfigureAwait(false);
            if (loaded.Errors.Count > 0)
            {
                return new DryCompileResult(loaded.Errors, [], [], []);
            }

            await duck.ExecuteAsync("create schema if not exists staging", ct).ConfigureAwait(false);
            if (lockDown)
            {
                await LockDownAsync(duck, ct).ConfigureAwait(false);
            }

            foreach (var node in dag.Nodes)
            {
                ct.ThrowIfCancellationRequested();

                switch (node.Kind)
                {
                    case NodeKind.SourceLoad:
                        await HandleSourceLoadAsync(node, duck, available, undeclared, bindSchemas ? schemas : null, ct).ConfigureAwait(false);
                        break;
                    case NodeKind.Pipeline:
                        await HandlePipelineAsync(node, duck, available, errors, skipped, warnings, bindSchemas ? schemas : null, lockDown, ct).ConfigureAwait(false);
                        break;
                    case NodeKind.Check:
                    case NodeKind.SinkWrite:
                        break; // not dry-compiled
                    default:
                        throw new ArgumentOutOfRangeException(nameof(dag), node.Kind, "unknown node kind");
                }
            }
        }

        return new DryCompileResult(errors, skipped, undeclared, warnings) { OutputSchemas = schemas };
    }

    private static async Task HandleSourceLoadAsync(
        DagNode node, IDuckSession duck, HashSet<NodeId> available, List<string> undeclared,
        Dictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas, CancellationToken ct)
    {
        var def = (SourceDatasetDef)node.Definition;
        if (def.Dataset.Columns is not { Count: > 0 } columns)
        {
            undeclared.Add($"{def.Source.Name}.{def.Dataset.Name}");
            return;
        }

        // A variant: column is VARIANT once landed, whatever its contract type, so pipeline SQL reading its
        // fields binds here; one the contract does not declare (a JSON file's `record`) is added.
        var variant = def.Dataset.Variant;
        var columnDdl = string.Join(", ",
            columns.Select(kv => $"{ArrowInterop.QuoteQualified(kv.Key)} " +
                    (variant.Contains(kv.Key, StringComparer.OrdinalIgnoreCase) ? "VARIANT" : ContractTypes.ToDuckDdl(kv.Value)))
                .Concat(variant.Where(v => !columns.Keys.Contains(v, StringComparer.OrdinalIgnoreCase))
                    .Select(v => $"{ArrowInterop.QuoteQualified(v)} VARIANT")));
        await duck.ExecuteAsync($"create table {StagingRelation(node.Name)} ({columnDdl})", ct).ConfigureAwait(false);
        available.Add(node.Id);
        await BindAsync(node, duck, schemas, ct).ConfigureAwait(false);
    }

    private static async Task BindAsync(DagNode node, IDuckSession duck,
        Dictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas, CancellationToken ct)
    {
        if (schemas is null)
        {
            return;
        }

        schemas[node.Id] = [.. (await StagedColumns.DescribeAsync(duck, StagingRelation(node.Name), ct).ConfigureAwait(false))
            .Select(c => new BoundColumn(c.Name, c.Type))];
    }

    private static async Task HandlePipelineAsync(
        DagNode node, IDuckSession duck, HashSet<NodeId> available, List<PzError> errors, List<string> skipped,
        List<PzWarning> warnings, Dictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas, bool lockedDown, CancellationToken ct)
    {
        if (!node.DependsOn.All(available.Contains))
        {
            skipped.Add(node.Name);
            return;
        }

        var def = (PipelineDef)node.Definition;
        var isView = string.Equals(def.Materialization, "view", StringComparison.OrdinalIgnoreCase);
        var relationKind = isView ? "view" : "table";
        var sql = $"create {relationKind} {StagingRelation(node.Name)} as select * from ({node.RenderedSql}) q limit 0";

        try
        {
            await duck.ExecuteAsync(sql, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The raw DuckDB message is sanitized the same way native scan/copy failures are
            // (NativeStatementRedactor.SanitizeEngineMessage) before it can reach a PzError -- a
            // parser/binder error's "LINE <n>: ..." context block would otherwise echo the dry-compiled
            // SQL verbatim. Only the first summary line of the DuckDB message is kept, which is already
            // enough to name the offending identifier.
            var sanitized = NativeStatementRedactor.SanitizeEngineMessage(ex.Message);
            var firstLine = sanitized.Split('\n', 2)[0];
            if (lockedDown && IsLockedOut(firstLine))
            {
                // The SQL reads a file or URL itself; a locked-down dry compile cannot tell whether that binds.
                skipped.Add(node.Name);
                return;
            }

            // An unknown function is often one from a DuckDB extension the project never listed.
            var unknownFunction = firstLine.Contains("Function with name", StringComparison.Ordinal)
                && firstLine.Contains("does not exist", StringComparison.Ordinal);
            errors.Add(new PzError(PzErrorCode.SqlDryCompile, firstLine, def.FilePath, null,
                unknownFunction
                    ? "if this function comes from a DuckDB extension, list it under extensions: in project.yml; " +
                      "otherwise fix the SQL"
                    : "fix the SQL or the declared columns: contract"));
            return;
        }

        available.Add(node.Id);
        await BindAsync(node, duck, schemas, ct).ConfigureAwait(false);

        var documented = def.ColumnIntents.Where(c => c.Description is not null || c.Pii).ToList();
        if (def.RedactedColumns.Count > 0 || documented.Count > 0)
        {
            await WarnOnMissingMarksAsync(node, def, documented, duck, warnings, ct).ConfigureAwait(false);
        }
    }

    /// <summary>PZ0403 for each sidecar redact mark that names no column of the dry-materialized output
    /// (DuckDB identifiers fold case, so the match ignores it).</summary>
    private static async Task WarnOnMissingMarksAsync(DagNode node, PipelineDef def,
        IReadOnlyList<ColumnIntent> documented, IDuckSession duck, List<PzWarning> warnings, CancellationToken ct)
    {
        var columns = (await StagedColumns.DescribeAsync(duck, StagingRelation(node.Name), ct).ConfigureAwait(false))
            .Select(c => c.Name).ToList();
        var output = columns.ToHashSet(StringComparer.OrdinalIgnoreCase);
        warnings.AddRange(IntentChecks.UnknownColumns(documented, columns, def.FilePath, $"pipeline '{node.Name}'"));
        foreach (var mark in def.RedactedColumns.Where(m => !output.Contains(m)))
        {
            warnings.Add(new PzWarning(PzErrorCode.RedactedColumnNotInOutput,
                $"pipeline '{node.Name}': columns: marks '{mark}' redact: true, but the pipeline does not " +
                "output that column, so the mark protects nothing.",
                def.FilePath, null,
                "fix the name in this pipeline's sidecar columns: list under pipelines/configs/, or remove the entry"));
        }
    }

    /// <summary>Turns off every way out of the session, then locks the configuration so no statement turns it back
    /// on. The settings that may not exist in every DuckDB build are best effort; external access and the lock are
    /// not.</summary>
    private static async Task LockDownAsync(IDuckSession duck, CancellationToken ct)
    {
        foreach (var setting in new[] { "autoinstall_known_extensions = false", "autoload_known_extensions = false",
            "allow_community_extensions = false" })
        {
            try
            {
                await duck.ExecuteAsync($"set {setting}", ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Not settable in this build or state; external access below is what holds.
            }
        }

        await duck.ExecuteAsync("set enable_external_access = false", ct).ConfigureAwait(false);
        await duck.ExecuteAsync("set lock_configuration = true", ct).ConfigureAwait(false);
    }

    private static bool IsLockedOut(string message) =>
        message.Contains("Permission Error", StringComparison.OrdinalIgnoreCase)
        || message.Contains("disabled by configuration", StringComparison.OrdinalIgnoreCase)
        || message.Contains("disabled through configuration", StringComparison.OrdinalIgnoreCase)
        || message.Contains("external access", StringComparison.OrdinalIgnoreCase);

    private static string StagingRelation(string name) => $"staging.{ArrowInterop.QuoteQualified(name)}";
}
