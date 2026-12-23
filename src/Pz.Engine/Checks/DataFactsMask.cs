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
    public static NodeResult Apply(NodeResult result, DagNode node, CheckSampleMask? mask,
        Pz.Engine.Execution.RunSecrets? secrets = null)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(node);
        if (result.CheckObserved is null && result.DataAsOf is null)
        {
            return result;
        }

        var names = Names(node);
        // Sticky: a fact recorded under a mask keeps its flag, and a value CountsOnly() removed is never restored.
        var withholds = mask is not { WithholdsAnything: false };
        var observed = result.CheckObserved is { } o
            ? (Withholds(mask, node, o.Metric == CheckObserved.MetricAgeSeconds, names) || AltersUnder(o.Latest, secrets)
                ? o.CountsOnly() : o) with
            {
                Masked = o.Masked is true || withholds ? true : null,
            }
            : null;
        var dataAsOf = result.DataAsOf is { } d
            ? (mask is null || !IsBareName(d.Column) || mask.WithholdsValueOf(d.Column, names) || AltersUnder(d.Max, secrets)
                ? d.CountsOnly() : d) with
            {
                Masked = d.Masked is true || withholds ? true : null,
            }
            : null;
        return result with { CheckObserved = observed, DataAsOf = dataAsOf };
    }

    // A qualified or quoted reference (orders.ts, "Ts") is not matched by name here: withheld rather than guessed. The
    // probe already resolved it with CheckSampleMask.WithholdsReference for a fact measured in this run.
    private static bool Withholds(CheckSampleMask? mask, DagNode node, bool valueFact, IReadOnlyList<string?> names) =>
        valueFact && node.Definition is CheckNodeDef def && def.Check.Columns.Count > 0
        && (mask is null || !IsBareName(def.Check.Columns[0]) || mask.WithholdsValueOf(def.Check.Columns[0], names));

    private static bool IsBareName(string column) =>
        column.Length > 0 && column.All(c => char.IsLetterOrDigit(c) || c == '_');

    // A value a run secret would alter when masked is withheld whole, as EventTimeProbe does.
    private static bool AltersUnder(string? value, Pz.Engine.Execution.RunSecrets? secrets) =>
        value is not null && secrets is not null && NativeStatementRedactor.MaskSecrets(value, secrets) != value;

    private static IReadOnlyList<string?> Names(DagNode node) => node.Definition switch
    {
        CheckNodeDef check => [check.PipelineName, node.Name, node.Label],
        SinkOutputDef sink => [sink.Output.Input, node.Name, node.Label],
        _ => [node.Name, node.Label],
    };

    /// <summary>A check's failure or warning message quotes cell values (a sample, a newest value). With
    /// <paramref name="countsOnly"/> set, or when the fact was recorded under a mask, the reader gets the counts the
    /// check measured instead: the pz_profile counts-only rule, for the agent and for anything an agent may read.</summary>
    public static string CheckMessage(string message, CheckObserved? observed, bool countsOnly)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (!countsOnly && observed?.Masked is not true)
        {
            return message;
        }

        const string Why = "the message is withheld while the project marks or hides columns";
        if (observed is null)
        {
            return $"check failed ({Why})";
        }

        var counts = observed.CountsOnly();
        var value = counts.Value is { } v ? v.ToString(System.Globalization.CultureInfo.InvariantCulture) : "withheld";
        var bound = string.Join(", ", new[]
        {
            counts.Bound.Min is { } min ? $"min {min}" : null,
            counts.Bound.Max is { } max ? $"max {max}" : null,
        }.Where(b => b is not null));
        var rows = counts.Rows is { } r ? $" of {r} rows" : "";
        return $"check {(counts.Passed ? "passed" : "failed")}: {counts.Metric}={value} {counts.Unit}{rows}, bound {bound} ({Why})";
    }
}
