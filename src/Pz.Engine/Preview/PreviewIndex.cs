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

    /// <summary>Every name the relation is known by that a policy rule may be written against: the node's internal
    /// name (the relation without <c>staging.</c>), its canonical name (<c>connection.entity</c> for a source, unfolded)
    /// and every index key that points at the same relation. Never empty.</summary>
    public IReadOnlyList<string> Names { get; init; } = [];

    /// <summary><see cref="Names"/>, or the internal name when the target was built without them.</summary>
    public IReadOnlyList<string> PolicyNames =>
        Names.Count > 0 ? Names : [Relation.StartsWith("staging.", StringComparison.Ordinal) ? Relation["staging.".Length..] : Relation];

    /// <summary>The columns whose values <paramref name="actor"/> must not see: every redacted column, and for an
    /// AI actor the pii ones too.</summary>
    public IReadOnlyList<string> MaskedFor(ActorKind actor) => Mask(RedactedColumns, PiiColumns, actor);

    public static IReadOnlyList<string> Mask(IReadOnlyList<string> redacted, IReadOnlyList<string> pii, ActorKind actor) =>
        actor == ActorKind.Ai && pii.Count > 0 ? [.. redacted.Concat(pii).Distinct(StringComparer.OrdinalIgnoreCase)] : redacted;

    /// <summary>The one rule for which columns of a compiled node <paramref name="actor"/> must not see: every
    /// sampler of row values (fresh preview, change report samples) goes through it, as the run preview does through
    /// <see cref="MaskedFor"/>. A node that is neither a source load nor a pipeline has no marks.</summary>
    public static IReadOnlyList<string> MarksOf(DagNode node, ActorKind actor) => node.Definition switch
    {
        SourceDatasetDef source => Mask(source.Dataset.RedactedColumns, IntentRules.PiiColumns(source.Source, source.Dataset), actor),
        PipelineDef pipeline => Mask(pipeline.RedactedColumns, [.. pipeline.ColumnIntents.Where(c => c.Pii).Select(c => c.Name)], actor),
        _ => [],
    };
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
        // Every row of a relation carries all of its names, so a hide rule is judged against each of them whichever
        // key a caller looked the relation up by.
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
                            IntentRules.PiiColumns(source.Source, source.Dataset),
                            [node.Name, NodeLabels.ForSource(source.Source.Name, source.Dataset.Name), .. Label(node)]));
                        break;
                    case NodeKind.Pipeline:
                        var pipeline = (PipelineDef)node.Definition;
                        nodes.Add(NodeRow(key, node.Name, pipeline.RedactedColumns,
                            [.. pipeline.ColumnIntents.Where(c => c.Pii).Select(c => c.Name)], [node.Name, .. Label(node)]));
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
            $"create or replace table {NodesTable} (node varchar, relation varchar, redacted_columns varchar[], pii_columns varchar[], names varchar[])", ct)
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
        var pii = await HasColumnAsync(duck, "pii_columns", ct).ConfigureAwait(false) ? "pii_columns" : "[]::varchar[]";
        var target = await duck.ScalarAsync<string>(
            $"select coalesce((select to_json({{'relation': relation, 'marks': redacted_columns, 'pii': {pii}}})::varchar " +
            $"from {NodesTable} where node = '{name}' limit 1), '')", ct).ConfigureAwait(false);
        if (target.Length > 0)
        {
            using var json = JsonDocument.Parse(target);
            var relation = json.RootElement.GetProperty("relation").GetString()!;
            var marks = json.RootElement.GetProperty("marks").EnumerateArray().Select(m => m.GetString()!).ToList();
            var piiMarks = json.RootElement.GetProperty("pii").EnumerateArray().Select(m => m.GetString()!).ToList();
            var names = await NamesOfAsync(duck, relation, ct).ConfigureAwait(false);
            return new PreviewLookup(new PreviewTarget(node, relation, marks) { PiiColumns = piiMarks, Names = names }, null,
                IndexPresent: true);
        }

        var kind = await duck.ScalarAsync<string>(
            $"select coalesce((select kind from {ExcludedTable} where node = '{name}' limit 1), '')", ct)
            .ConfigureAwait(false);
        return new PreviewLookup(null, kind.Length > 0 ? kind : null, IndexPresent: true);
    }

    private static async Task<bool> HasColumnAsync(IDuckSession duck, string column, CancellationToken ct) =>
        await duck.ScalarAsync<long>(
            "select count(*) from duckdb_columns() where database_name = current_database() " +
            $"and schema_name = 'pz_meta' and table_name = 'preview_nodes' and column_name = '{column}'", ct)
            .ConfigureAwait(false) > 0;

    /// <summary>Every name of <paramref name="relation"/>: its internal name, each index key that points at it and,
    /// for a run indexed since names were stored, each stored name (the unfolded canonical name among them).</summary>
    private static async Task<IReadOnlyList<string>> NamesOfAsync(IDuckSession duck, string relation, CancellationToken ct)
    {
        var stored = await HasColumnAsync(duck, "names", ct).ConfigureAwait(false) ? "names" : "[]::varchar[]";
        var json = await duck.ScalarAsync<string>(
            $"select coalesce(to_json(list_distinct(flatten(list(list_concat([node], {stored})))))::varchar, '[]') " +
            $"from {NodesTable} where relation = '{PzMeta.Escape(relation)}'", ct).ConfigureAwait(false);
        using var names = JsonDocument.Parse(json);
        var all = new SortedSet<string>(StringComparer.Ordinal) { relation["staging.".Length..] };
        foreach (var name in names.RootElement.EnumerateArray())
        {
            if (name.GetString() is { Length: > 0 } text)
            {
                all.Add(text);
            }
        }

        return [.. all];
    }

    private static IEnumerable<string> Label(DagNode node) => node.Label is { } label ? [label] : [];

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
            (includePii && await HasColumnAsync(duck, "pii_columns", ct).ConfigureAwait(false)
                ? "where len(redacted_columns) > 0 or len(pii_columns) > 0"
                : "where len(redacted_columns) > 0"), ct).ConfigureAwait(false);
        using var json = JsonDocument.Parse(names);
        return [.. json.RootElement.EnumerateArray().Select(n => n.GetString()!)];
    }

    /// <summary>Every column name the run marked on any node it indexed: redacted for everyone, plus pii for an AI actor.
    /// A marked column can pass through a node that does not mark it again, so a preview masks the whole set.</summary>
    public static async Task<IReadOnlyList<string>> RunMarksAsync(IDuckSession duck, ActorKind actor, CancellationToken ct)
    {
        var pii = actor == ActorKind.Ai && await HasColumnAsync(duck, "pii_columns", ct).ConfigureAwait(false);
        var names = await duck.ScalarAsync<string>(
            "select coalesce(to_json(list(distinct c))::varchar, '[]') from (" +
            $"select unnest(redacted_columns) as c from {NodesTable}" +
            (pii ? $" union all select unnest(pii_columns) as c from {NodesTable}" : "") + ")", ct).ConfigureAwait(false);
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

        var relations = await duck.ScalarAsync<string>(
            $"select coalesce(to_json(list(distinct relation order by relation))::varchar, '[]') from {NodesTable}", ct)
            .ConfigureAwait(false);
        var hidden = new List<string>();
        using var json = JsonDocument.Parse(relations);
        foreach (var entry in json.RootElement.EnumerateArray())
        {
            var relation = entry.GetString()!;
            if (!relation.StartsWith("staging.", StringComparison.Ordinal))
            {
                continue;
            }

            // A hide rule is judged against every name of the relation (internal, canonical, each label key); a hidden
            // column is reported once, under the internal name the relation is called by.
            var node = relation["staging.".Length..];
            var names = await NamesOfAsync(duck, relation, ct).ConfigureAwait(false);

            try
            {
                var quoted = node.Replace("\"", "\"\"", StringComparison.Ordinal);
                var columns = await duck.ScalarAsync<string>(
                    "select coalesce(to_json(list(column_name))::varchar, '[]') from (describe select * from " +
                    $"staging.\"{quoted}\")", ct)
                    .ConfigureAwait(false);
                using var columnList = JsonDocument.Parse(columns);
                hidden.AddRange(columnList.RootElement.EnumerateArray().Select(c => c.GetString()!)
                    .Where(c => ColumnHiding.IsHidden(hide, names, c)).Select(c => $"{node}.{c}"));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // A node that did not run has no relation to read columns from.
            }
        }

        return hidden;
    }

    private static string NodeRow(string key, string node, IReadOnlyList<string> marks, IReadOnlyList<string> pii,
        IReadOnlyList<string> names)
    {
        static string List(IReadOnlyList<string> names) =>
            "[" + string.Join(", ", names.Select(m => $"'{PzMeta.Escape(m)}'")) + "]::varchar[]";
        return $"('{PzMeta.Escape(key)}', 'staging.{PzMeta.Escape(node)}', {List(marks)}, {List(pii)}, " +
            $"{List([.. names.Distinct(StringComparer.Ordinal)])})";
    }

    private static string ExcludedRow(string node, string kind) => $"('{PzMeta.Escape(node)}', '{kind}')";
}
