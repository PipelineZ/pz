using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Policy;
using Pz.Engine.State;

namespace Pz.Host.Policy;

/// <summary>Derives the hashable effect items of a set of compiled nodes: sink writes (connection, entity,
/// strategy, merge keys), the watermark and sync state an incremental or cdc source would advance and, with a full
/// refresh, the stored state it would ignore. Nothing executes: the facts come from the compiled DAG, whose node ids
/// are content-addressed over the SQL, so edited SQL moves the hash without SQL text entering it. The sandbox change
/// report builds its <c>hash_inputs</c> through this same method, so a plan and a report hash alike.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class EffectCalculator
{
    /// <summary>The items for <paramref name="nodes"/>, in canonical order.</summary>
    public static IReadOnlyList<ChangeEffectItem> Items(IEnumerable<DagNode> nodes, bool fullRefresh = false)
    {
        var items = new List<ChangeEffectItem>();
        foreach (var node in nodes)
        {
            switch (node.Definition)
            {
                case SinkOutputDef sink:
                    var merging = string.Equals(sink.Output.Mode, "merge", StringComparison.Ordinal);
                    items.Add(new ChangeEffectItem
                    {
                        Kind = "sink_write",
                        NodeId = node.Id.Value,
                        Target = $"{sink.Sink.Name}/{sink.Output.Name}",
                        Strategy = sink.Output.Mode,
                        MergeKeys = merging ? sink.Output.Keys : null,
                        Duplicates = sink.Output.Duplicates,
                    });
                    break;

                case SourceDatasetDef source:
                    var mode = source.Dataset.SyncMode;
                    var key = WatermarkStore.Key(source.Source.Name, source.Dataset.Name);
                    if (mode?.Incremental is not null)
                    {
                        items.Add(new ChangeEffectItem { Kind = "watermark_advance", NodeId = node.Id.Value, Target = key });
                    }

                    if (mode?.Mode == SyncMode.Cdc)
                    {
                        items.Add(new ChangeEffectItem { Kind = "sync_advance", NodeId = node.Id.Value, Target = key });
                    }

                    if (fullRefresh && (mode?.Incremental is not null || mode?.Mode == SyncMode.Cdc))
                    {
                        items.Add(new ChangeEffectItem { Kind = "full_refresh", NodeId = node.Id.Value, Target = key });
                    }

                    break;
            }
        }

        return EffectsHasher.Sorted(items);
    }

    /// <summary>The effect of one state change a person asks for: <paramref name="strategy"/> is <c>rollback</c>,
    /// <c>clear</c>, <c>set</c> or <c>cdc_drop</c>, <paramref name="target"/> the <c>source.dataset</c> key.</summary>
    public static IReadOnlyList<ChangeEffectItem> StateOp(string strategy, string target) =>
        [new ChangeEffectItem { Kind = "state_op", NodeId = string.Empty, Target = target, Strategy = strategy }];

    /// <summary>The connections the source nodes of <paramref name="nodes"/> read.</summary>
    public static IReadOnlyList<string> SourceConnections(IEnumerable<DagNode> nodes) =>
        [.. nodes.Select(n => n.Definition).OfType<SourceDatasetDef>().Select(d => d.Source.Name)];

    /// <summary>The connections the sink nodes of <paramref name="nodes"/> write.</summary>
    public static IReadOnlyList<string> SinkConnections(IEnumerable<DagNode> nodes) =>
        [.. nodes.Select(n => n.Definition).OfType<SinkOutputDef>().Select(d => d.Sink.Name)];

    /// <summary>What an approval of a changed set must show: the items that appeared, vanished or changed by
    /// (kind, node id), against <paramref name="approved"/>. Item text carries no SQL and no connection value.</summary>
    internal static IReadOnlyList<string> Describe(IReadOnlyList<ChangeEffectItem> now, IReadOnlyList<ChangeEffectItem>? approved)
    {
        string Line(ChangeEffectItem i) =>
            $"{i.Kind} {i.Target}" + (i.Strategy is null ? "" : $" [{i.Strategy}]") + $" (node {i.NodeId})";
        if (approved is null)
        {
            return [.. now.Select(i => $"now: {Line(i)}")];
        }

        var before = approved.ToDictionary(i => (i.Kind, i.NodeId));
        var after = now.ToDictionary(i => (i.Kind, i.NodeId));
        var lines = new List<string>();
        lines.AddRange(after.Where(a => !before.ContainsKey(a.Key)).Select(a => $"added: {Line(a.Value)}"));
        lines.AddRange(before.Where(b => !after.ContainsKey(b.Key)).Select(b => $"removed: {Line(b.Value)}"));
        lines.AddRange(after.Where(a => before.TryGetValue(a.Key, out var b) &&
            !EffectsHasher.Canonical([a.Value]).AsSpan().SequenceEqual(EffectsHasher.Canonical([b])))
            .Select(a => $"changed: {Line(a.Value)}"));
        return lines;
    }

    /// <summary>The policy decisions for <paramref name="operation"/> over <paramref name="nodes"/>.</summary>
    internal static IReadOnlyList<PolicyDecision> Decide(
        PolicyScope scope, PolicyOperation operation, IReadOnlyList<DagNode> nodes, IReadOnlyList<ChangeEffectItem> items) =>
        PolicyEvaluator.Evaluate(new PolicyContext(scope, operation, items, SourceConnections(nodes), SinkConnections(nodes)));
}
