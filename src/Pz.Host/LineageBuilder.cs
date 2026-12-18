using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Engine.Artifacts;
using Pz.Engine.Validation;

namespace Pz.Host;

/// <summary>Column lineage of a compiled project, node by node in topological order. A pipeline's lineage is its
/// rendered SQL read by <see cref="ISqlAstReader.AnalyzeLineage"/> against the columns of the relations it reads: a
/// source load's declared contract, else the latest local run's observed schema, and an upstream pipeline's bound
/// output schema, else its own lineage. A sink write maps one to one from the pipeline that feeds it. Analysis
/// only: nothing here reaches a node id, the planner or an artifact.</summary>
internal static class LineageBuilder
{
    public sealed record Built(IReadOnlyDictionary<NodeId, NodeLineage> Lineage, IReadOnlyList<string> Notices);

    public static Built Build(
        CompiledDag dag, IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>> schemas, PriorRun? prior,
        ISqlAstReader reader)
    {
        var observed = (prior?.Nodes ?? [])
            .Where(n => n.Kind == "SourceLoad" && n.Observed is not null)
            .GroupBy(n => n.Id, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<string>)[.. g.First().Observed!.Columns.Select(c => c.Name)],
                StringComparer.Ordinal);

        var byRelation = new Dictionary<string, DagNode>(StringComparer.OrdinalIgnoreCase);
        foreach (var node in dag.Nodes)
        {
            if (RelationOf(node) is { } relation)
            {
                byRelation.TryAdd(relation, node);
            }
        }

        var lineage = new Dictionary<NodeId, NodeLineage>();
        var columnsOf = new Dictionary<NodeId, IReadOnlyList<string>>();
        var notices = new List<string>();

        foreach (var node in dag.Nodes)
        {
            switch (node.Kind)
            {
                case NodeKind.SourceLoad:
                    if (schemas.TryGetValue(node.Id, out var declared))
                    {
                        columnsOf[node.Id] = [.. declared.Select(c => c.Name)];
                    }
                    else if (observed.TryGetValue(node.Id.Value, out var seen))
                    {
                        columnsOf[node.Id] = seen;
                    }

                    break;
                case NodeKind.Pipeline:
                    Pipeline(node, dag, schemas, byRelation, reader, lineage, columnsOf, notices);
                    break;
                case NodeKind.SinkWrite:
                    Sink(node, byRelation, lineage);
                    break;
            }
        }

        return new Built(lineage, notices);
    }

    private static string? RelationOf(DagNode node) => node.Definition switch
    {
        SourceDatasetDef source => StagingName.ForSourceLoad(source.Source.Name, source.Dataset.Name),
        PipelineDef => node.Name,
        _ => null,
    };

    private static void Pipeline(
        DagNode node, CompiledDag dag, IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>> schemas,
        Dictionary<string, DagNode> byRelation, ISqlAstReader reader, Dictionary<NodeId, NodeLineage> lineage,
        Dictionary<NodeId, IReadOnlyList<string>> columnsOf, List<string> notices)
    {
        if (string.IsNullOrWhiteSpace(node.RenderedSql))
        {
            return;
        }

        var byId = dag.Nodes.ToDictionary(n => n.Id);
        var inputColumns = new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase);
        foreach (var dependency in node.DependsOn.Where(byId.ContainsKey).Select(d => byId[d]))
        {
            if (RelationOf(dependency) is { } relation && columnsOf.TryGetValue(dependency.Id, out var upstream))
            {
                inputColumns[relation] = upstream;
            }
        }

        var result = reader.AnalyzeLineage(node.RenderedSql, inputColumns);
        if (!result.Available)
        {
            notices.Add($"lineage unavailable for pipeline '{node.Name}': {result.UnavailableReason}");
            return;
        }

        var bound = schemas.GetValueOrDefault(node.Id);
        var names = bound is not null && bound.Count == result.Columns.Count
            ? bound.Select(c => c.Name).ToList()
            : null;
        var columns = result.Columns.Select((c, i) => new LineageColumn
        {
            Name = names?[i] ?? c.Name,
            Ordinal = c.Ordinal,
            Class = c.Class,
            Inputs = [.. c.Inputs.Select(i2 => Input(i2, byRelation))],
            Via = c.Via,
            OpaqueReason = c.OpaqueReason,
        }).ToList();

        foreach (var star in result.Columns.Where(c => c.OpaqueReason == "unbound_star"))
        {
            var relations = string.Join(", ", star.Inputs.Select(i => i.Relation).Distinct(StringComparer.Ordinal));
            notices.Add($"pipeline '{node.Name}': select * over {relations} has no known columns; " +
                "declare a columns: contract for the source or run the project once");
        }

        lineage[node.Id] = new NodeLineage
        {
            Columns = columns,
            FilterOnly = [.. result.FilterOnly.Select(i => Input(i, byRelation))],
            JoinKeys = [.. result.JoinKeys.Select(i => Input(i, byRelation))],
        };

        // What a consumer's star expands from: the bound output schema, else the lineage's own column names
        // when none of them stands for an unexpanded star.
        if (bound is not null)
        {
            columnsOf[node.Id] = [.. bound.Select(c => c.Name)];
        }
        else if (columns.All(c => c.OpaqueReason is not "unbound_star"))
        {
            columnsOf[node.Id] = [.. columns.Select(c => c.Name)];
        }
    }

    private static void Sink(DagNode node, Dictionary<string, DagNode> byRelation, Dictionary<NodeId, NodeLineage> lineage)
    {
        if (node.Definition is not SinkOutputDef sink
            || !byRelation.TryGetValue(sink.Output.Input ?? "", out var feeder)
            || !lineage.TryGetValue(feeder.Id, out var upstream))
        {
            return;
        }

        lineage[node.Id] = new NodeLineage
        {
            Columns = [.. upstream.Columns.Select(c => new LineageColumn
            {
                Name = c.Name,
                Ordinal = c.Ordinal,
                Class = LineageClasses.Direct,
                Inputs = [new LineageInput { Node = feeder.Id.Value, Relation = feeder.Name, Column = c.Name }],
            })],
        };
    }

    private static LineageInput Input(LineageRelationColumn input, Dictionary<string, DagNode> byRelation) => new()
    {
        Node = byRelation.TryGetValue(input.Relation, out var node) ? node.Id.Value : null,
        Relation = input.Relation,
        Column = input.Column,
    };
}
