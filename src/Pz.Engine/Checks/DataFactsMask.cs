using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Engine.Execution;

namespace Pz.Engine.Checks;

/// <summary>The one place a node's data facts meet the run's current mask before they are recorded: a fact measured
/// in this run and one a <c>pz retry</c> carries forward from an earlier run both pass through
/// <see cref="Apply"/>, so a mark added since that run applies to what this run records.</summary>
public static class DataFactsMask
{
    /// <summary><paramref name="result"/>'s facts under <paramref name="mask"/>: a value whose column the mask withholds
    /// (or any value, with no mask) is reduced to counts, and <c>masked: true</c> is set while the mask withholds
    /// anything, so a reader that applies the AI counts-only rule knows to.</summary>
    public static NodeResult Apply(NodeResult result, DagNode node, CheckSampleMask? mask)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(node);
        if (result.CheckObserved is null && result.DataAsOf is null)
        {
            return result;
        }

        var names = Names(node);
        var masked = mask is not { WithholdsAnything: false } ? true : (bool?)null;
        var observed = result.CheckObserved is { } o
            ? (Withholds(mask, node, o.Metric == CheckObserved.MetricAgeSeconds, names) ? o.CountsOnly() : o) with
            {
                Masked = masked,
            }
            : null;
        var dataAsOf = result.DataAsOf is { } d
            ? (mask is null || mask.WithholdsValueOf(d.Column, names) ? d.CountsOnly() : d) with { Masked = masked }
            : null;
        return result with { CheckObserved = observed, DataAsOf = dataAsOf };
    }

    private static bool Withholds(CheckSampleMask? mask, DagNode node, bool valueFact, IReadOnlyList<string?> names) =>
        valueFact && node.Definition is CheckNodeDef def && def.Check.Columns.Count > 0
        && (mask is null || mask.WithholdsValueOf(def.Check.Columns[0], names));

    private static IReadOnlyList<string?> Names(DagNode node) => node.Definition switch
    {
        CheckNodeDef check => [check.PipelineName, node.Name, node.Label],
        SinkOutputDef sink => [sink.Output.Input, node.Name, node.Label],
        _ => [node.Name, node.Label],
    };
}
