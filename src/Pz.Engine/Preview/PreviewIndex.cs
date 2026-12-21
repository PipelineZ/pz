using System.Text;
using System.Text.Json;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Preview;

/// <summary>Who is looking at the values. <c>redact: true</c> hides a column from everyone; <c>pii: true</c> from
/// <see cref="Ai"/> only: a person at the CLI sees it, an agent behind MCP does not.</summary>
public enum ActorKind
{
    Human,
    Ai,
}

/// <summary>A node <c>pz preview</c> can sample from a run: its staging relation and the redaction marks
/// the run was compiled with. <see cref="PiiColumns"/> are the columns marked <c>pii: true</c>.</summary>
public sealed record PreviewTarget(string Node, string Relation, IReadOnlyList<string> RedactedColumns)
{
    public IReadOnlyList<string> PiiColumns { get; init; } = [];

    /// <summary>The columns whose values <paramref name="actor"/> must not see: every redacted column, and for an
    /// AI actor the pii ones too.</summary>
    public IReadOnlyList<string> MaskedFor(ActorKind actor) => Mask(RedactedColumns, PiiColumns, actor);

    public static IReadOnlyList<string> Mask(IReadOnlyList<string> redacted, IReadOnlyList<string> pii, ActorKind actor) =>
        actor == ActorKind.Ai && pii.Count > 0 ? [.. redacted.Concat(pii).Distinct(StringComparer.OrdinalIgnoreCase)] : redacted;
}

/// <summary>What the index says about one node name. <see cref="IndexPresent"/> is false for a staging
/// file written before the index existed (an older pz).</summary>
public sealed record PreviewLookup(PreviewTarget? Target, string? ExcludedKind, bool IndexPresent);

/// <summary>The preview index every run writes into its own <c>staging.duckdb</c>, so <c>pz preview
/// --run-dir</c> needs nothing but that file: no project, no source. <see cref="NodesTable"/> is part of the
/// contract with PipelineX; <see cref="ExcludedTable"/> is pz-internal and only lets a run-mode preview tell
/// "not previewable" (PZ0538) from "unknown node" without the project.</summary>
public static class PreviewIndex
{
    public const string NodesTable = "pz_meta.preview_nodes";

    /// <summary><c>(node VARCHAR, kind VARCHAR)</c>, kind one of <c>check</c>, <c>sink_write</c>,
    /// <c>ephemeral</c>.</summary>
    public const string ExcludedTable = "pz_meta.preview_excluded";

    /// <summary>Indexes the whole compiled DAG, not only the selection: a node outside the selection is
    /// listed and answered by "relation missing", like a node that failed. <paramref name="pipelines"/>
    /// supplies the ephemeral pipelines, which are inlined and have no DAG node.</summary>
    public static async Task WriteAsync(IDuckSession duck, CompiledDag dag, IReadOnlyList<PipelineDef> pipelines,
        CancellationToken ct)
    {
        await PzMeta.EnsureSchemaAsync(duck, ct).ConfigureAwait(false);

        var nodes = new List<string>();
        var excluded = new List<string>();
        // A node is listed under its name and, when it differs and no other node has it as its name, its
        // canonical label too (NodeLabels.Find's rule), so `pz preview raw.orders --run latest` finds the
        // relation `src_raw__orders`.
        var names = dag.Nodes.Select(n => n.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var node in dag.Nodes)
        {
            IEnumerable<string> keys = node.Label is { } label && label != node.Name && !names.Contains(label)
                ? [node.Name, label]
                : [node.Name];
            foreach (var key in keys)
            {
                switch (node.Kind)
                {
                    case NodeKind.SourceLoad:
                        var source = (SourceDatasetDef)node.Definition;
                        nodes.Add(NodeRow(key, node.Name, source.Dataset.RedactedColumns,
                            IntentRules.PiiColumns(source.Source, source.Dataset)));
                        break;
                    case NodeKind.Pipeline:
                        var pipeline = (PipelineDef)node.Definition;
                        nodes.Add(NodeRow(key, node.Name, pipeline.RedactedColumns,
                            [.. pipeline.ColumnIntents.Where(c => c.Pii).Select(c => c.Name)]));
                        break;
                    case NodeKind.Check:
                        excluded.Add(ExcludedRow(key, "check"));
                        break;
                    case NodeKind.SinkWrite:
                        excluded.Add(ExcludedRow(key, "sink_write"));
                        break;
                }
            }
        }

        excluded.AddRange(pipelines
            .Where(p => string.Equals(p.Materialization, "ephemeral", StringComparison.OrdinalIgnoreCase))
            .Select(p => ExcludedRow(p.Name, "ephemeral")));

        await duck.ExecuteAsync(
            $"create or replace table {NodesTable} (node varchar, relation varchar, redacted_columns varchar[], pii_columns varchar[])", ct)
            .ConfigureAwait(false);
        await duck.ExecuteAsync($"create or replace table {ExcludedTable} (node varchar, kind varchar)", ct)
            .ConfigureAwait(false);
        if (nodes.Count > 0)
        {
            await duck.ExecuteAsync($"insert into {NodesTable} values {string.Join(", ", nodes)}", ct)
                .ConfigureAwait(false);
        }

        if (excluded.Count > 0)
        {
            await duck.ExecuteAsync($"insert into {ExcludedTable} values {string.Join(", ", excluded)}", ct)
                .ConfigureAwait(false);
        }
    }

    /// <summary>Looks <paramref name="node"/> up by exact (ordinal) name.</summary>
    public static async Task<PreviewLookup> LookupAsync(IDuckSession duck, string node, CancellationToken ct)
    {
        var present = await duck.ScalarAsync<long>(
            "select count(*) from duckdb_tables() where database_name = current_database() " +
            "and schema_name = 'pz_meta' and table_name in ('preview_nodes', 'preview_excluded')", ct)
            .ConfigureAwait(false);
        if (present < 2)
        {
            return new PreviewLookup(null, null, IndexPresent: false);
        }

        var name = PzMeta.Escape(node);
        // A run written before pii marks existed has no such column: no pii was declared then.
        var pii = await HasPiiColumnAsync(duck, ct).ConfigureAwait(false) ? "pii_columns" : "[]::varchar[]";
        var target = await duck.ScalarAsync<string>(
            $"select coalesce((select to_json({{'relation': relation, 'marks': redacted_columns, 'pii': {pii}}})::varchar " +
            $"from {NodesTable} where node = '{name}' limit 1), '')", ct).ConfigureAwait(false);
        if (target.Length > 0)
        {
            using var json = JsonDocument.Parse(target);
            var relation = json.RootElement.GetProperty("relation").GetString()!;
            var marks = json.RootElement.GetProperty("marks").EnumerateArray().Select(m => m.GetString()!).ToList();
            var piiMarks = json.RootElement.GetProperty("pii").EnumerateArray().Select(m => m.GetString()!).ToList();
            return new PreviewLookup(new PreviewTarget(node, relation, marks) { PiiColumns = piiMarks }, null,
                IndexPresent: true);
        }

        var kind = await duck.ScalarAsync<string>(
            $"select coalesce((select kind from {ExcludedTable} where node = '{name}' limit 1), '')", ct)
            .ConfigureAwait(false);
        return new PreviewLookup(null, kind.Length > 0 ? kind : null, IndexPresent: true);
    }

    private static async Task<bool> HasPiiColumnAsync(IDuckSession duck, CancellationToken ct) =>
        await duck.ScalarAsync<long>(
            "select count(*) from duckdb_columns() where database_name = current_database() " +
            "and schema_name = 'pz_meta' and table_name = 'preview_nodes' and column_name = 'pii_columns'", ct)
            .ConfigureAwait(false) > 0;

    /// <summary>The nodes of the run that have at least one redacted column (or, with
    /// <paramref name="includePii"/>, one marked pii), in name order; null when the file carries no index (an
    /// older pz), so the caller cannot tell.</summary>
    public static async Task<IReadOnlyList<string>?> RedactedNodesAsync(IDuckSession duck, CancellationToken ct,
        bool includePii = false)
    {
        var present = await duck.ScalarAsync<long>(
            "select count(*) from duckdb_tables() where database_name = current_database() " +
            "and schema_name = 'pz_meta' and table_name = 'preview_nodes'", ct).ConfigureAwait(false);
        if (present < 1)
        {
            return null;
        }

        var names = await duck.ScalarAsync<string>(
            $"select coalesce(to_json(list(node order by node))::varchar, '[]') from {NodesTable} " +
            (includePii && await HasPiiColumnAsync(duck, ct).ConfigureAwait(false)
                ? "where len(redacted_columns) > 0 or len(pii_columns) > 0"
                : "where len(redacted_columns) > 0"), ct).ConfigureAwait(false);
        using var json = JsonDocument.Parse(names);
        return [.. json.RootElement.EnumerateArray().Select(n => n.GetString()!)];
    }

    /// <summary>The <c>node.column</c> names of the run's staged nodes that <paramref name="hide"/> hides; null when the
    /// file carries no index (an older pz), so the caller cannot tell.</summary>
    public static async Task<IReadOnlyList<string>?> HiddenColumnsAsync(
        IDuckSession duck, IReadOnlyList<string> hide, CancellationToken ct)
    {
        var present = await duck.ScalarAsync<long>(
            "select count(*) from duckdb_tables() where database_name = current_database() " +
            "and schema_name = 'pz_meta' and table_name = 'preview_nodes'", ct).ConfigureAwait(false);
        if (present < 1)
        {
            return null;
        }

        var nodes = await duck.ScalarAsync<string>(
            $"select coalesce(to_json(list({{'node': node, 'relation': relation}} order by node))::varchar, '[]') from {NodesTable}", ct)
            .ConfigureAwait(false);
        var hidden = new List<string>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        using var json = JsonDocument.Parse(nodes);
        foreach (var entry in json.RootElement.EnumerateArray())
        {
            var relation = entry.GetProperty("relation").GetString()!;
            if (!relation.StartsWith("staging.", StringComparison.Ordinal))
            {
                continue;
            }

            // Hide rules are judged against the node's internal name, the one its relation is named after, never
            // the key a row is listed under (a label row is an alias of the same relation).
            var node = relation["staging.".Length..];
            if (!seen.Add(node))
            {
                continue;
            }

            try
            {
                var quoted = node.Replace("\"", "\"\"", StringComparison.Ordinal);
                var columns = await duck.ScalarAsync<string>(
                    "select coalesce(to_json(list(column_name))::varchar, '[]') from (describe select * from " +
                    $"staging.\"{quoted}\")", ct)
                    .ConfigureAwait(false);
                using var names = JsonDocument.Parse(columns);
                hidden.AddRange(names.RootElement.EnumerateArray().Select(c => c.GetString()!)
                    .Where(c => ColumnHiding.IsHidden(hide, node, c)).Select(c => $"{node}.{c}"));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A node that did not run has no relation to read columns from.
            }
        }

        return hidden;
    }

    private static string NodeRow(string key, string node, IReadOnlyList<string> marks, IReadOnlyList<string> pii)
    {
        static string List(IReadOnlyList<string> names) =>
            "[" + string.Join(", ", names.Select(m => $"'{PzMeta.Escape(m)}'")) + "]::varchar[]";
        return $"('{PzMeta.Escape(key)}', 'staging.{PzMeta.Escape(node)}', {List(marks)}, {List(pii)})";
    }

    private static string ExcludedRow(string node, string kind) => $"('{PzMeta.Escape(node)}', '{kind}')";
}
