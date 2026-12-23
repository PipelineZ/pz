using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.State;

namespace Pz.Engine.Execution;

/// <summary>Materializes a pipeline's rendered SQL into its staging table or view. Ephemeral pipelines
/// have no DAG nodes, so every node this executor sees is table- or view-materialized.</summary>
public sealed class PipelineExecutor : INodeExecutor
{
    /// <summary>What a <c>node_sql</c> event shows in place of a watermark value whose cursor column is marked.</summary>
    internal const string WithheldLiteral = "NULL /* watermark withheld: the cursor column is marked */";

    public async Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct)
    {
        var def = (PipelineDef)node.Definition;
        var isView = string.Equals(def.Materialization, "view", StringComparison.OrdinalIgnoreCase);
        var relationKind = isView ? "VIEW" : "TABLE";

        // Rewrite each watermark() sentinel out of the rendered SQL before executing it --
        // a typed literal from the stored watermark when one exists (and this isn't a full-refresh run),
        // else NULL, which makes the compiler's NULL-guard arm (<expr> IS NULL OR ...) true and passes
        // every row. Empty WatermarkSubstitutions (the common case) leaves the SQL byte-untouched.
        var sql = node.RenderedSql!;
        var published = sql;
        foreach (var sub in node.WatermarkSubstitutions)
        {
            Watermark? stored = ctx.FullRefresh
                ? null
                : ctx.Watermarks?.Get(WatermarkStore.Key(sub.SourceName, sub.Dataset), ctx.Notice);
            // The declared type is a cross-check, not an input: the stored watermark carries its own
            // TypeName, and a first run (stored is null) renders NULL and needs no type at all. A dataset
            // with no columns: contract has a null CursorType -- nothing to
            // drift from, so the guard is skipped and the store's own type governs the literal.
            if (stored is not null && sub.CursorType is not null
                && !string.Equals(stored.TypeName, sub.CursorType, StringComparison.Ordinal))
            {
                var error = new PzError(PzErrorCode.UnsupportedCursorType,
                    $"pipeline '{node.Name}': stored watermark for '{sub.SourceName}.{sub.Dataset}' has cursor type " +
                    $"'{stored.TypeName}' but the declared cursor type is '{sub.CursorType}'",
                    def.FilePath, null, "run with --full-refresh, or align columns: with the stored watermark's type");
                return NodeResult.Failed(node, error);
            }

            var literal = stored is null ? "NULL" : CursorLiterals.Typed(stored.TypeName, stored.Value);
            // A marked cursor's value is a row value: --log-sql shows a placeholder where the statement has it.
            // No mask: nothing is known about what is marked, so the value is withheld (fail closed).
            var withheld = stored is not null && (ctx.CheckSamples is not { } mask || mask.WithholdsValueOf(stored.Cursor,
                [StagingName.ForSourceLoad(sub.SourceName, sub.Dataset), $"{sub.SourceName}.{sub.Dataset}"]));
            published = published.Replace($"'{sub.Sentinel}'", withheld ? WithheldLiteral : literal, StringComparison.Ordinal);
            sql = sql.Replace($"'{sub.Sentinel}'", literal, StringComparison.Ordinal);
        }

        // Built once and executed as published, so --log-sql shows the exact string DuckDB receives (but for a
        // withheld watermark value).
        var prefix = $"CREATE OR REPLACE {relationKind} staging.{node.Name} AS (";
        var statement = $"{prefix}{sql})";
        ctx.PublishNodeSql(node, $"{prefix}{published})");
        try
        {
            await ctx.Duck.ExecuteAsync(statement, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The position DuckDB reported, mapped back onto the pipeline file, rides beside the exception for the
            // terminal failure. Only the line and columns leave here, never the statement text the message echoes.
            if (node.SqlIsVerbatimRender && PositionedMessage(ex) is { } raw &&
                TryLocate(raw, statement, prefix.Length, sql, def.RawSql) is { } span)
            {
                ctx.FailureLocations[node.Id] = span;
            }

            throw;
        }

        var rows = isView
            ? 0L
            : await ctx.Duck.ScalarAsync<long>($"select count(*) from staging.{node.Name}", ct).ConfigureAwait(false);

        return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Success, rows, TimeSpan.Zero, null);
    }

    /// <summary>The first message in the exception chain that carries DuckDB's <c>LINE n:</c> position block.</summary>
    /// <summary>A message the locator cannot read loses its location, never the error it came with.</summary>
    private static PzSpan? TryLocate(string raw, string statement, int prefixLength, string sql, string template)
    {
        try
        {
            return SqlErrorLocator.Locate(raw, statement, prefixLength, sql, template);
        }
        catch (Exception)
        {
            return null;
        }
    }

    private static string? PositionedMessage(Exception ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e.Message.Contains("\nLINE ", StringComparison.Ordinal))
            {
                return e.Message;
            }
        }

        return null;
    }
}
