using Pz.Core.Dag;
using Pz.Engine.Preview;

namespace Pz.Engine.Checks;

/// <summary>Which values a failing check may show in its sample. A sample ends up in run_results.json, the NDJSON
/// events and what MCP returns, so it follows the strictest reader: every redacted and every pii column is withheld,
/// whoever ran the project, and so is every column a <c>hide_columns</c> glob of the environment matches, for either
/// actor. A <c>custom_sql</c> check's columns are whatever its SQL names them, so its sample is dropped whenever the
/// project withholds anything at all.</summary>
public sealed class CheckSampleMask
{
    private readonly Dictionary<string, (HashSet<string> Marks, string? Label)> _pipelines = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<string> _hide;

    public CheckSampleMask(IEnumerable<DagNode> nodes, IReadOnlyList<string>? hide)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        _hide = hide ?? [];
        var anyMarks = false;
        foreach (var node in nodes)
        {
            var marks = PreviewTarget.MarksOf(node, ActorKind.Ai);
            anyMarks |= marks.Count > 0;
            if (node.Definition is PipelineDef)
            {
                _pipelines[node.Name] = (marks.ToHashSet(StringComparer.OrdinalIgnoreCase), node.Label);
            }
        }

        WithholdsAnything = anyMarks || _hide.Count > 0;
    }

    /// <summary>True when any node has a redacted or pii column, or any column could be hidden by policy.</summary>
    public bool WithholdsAnything { get; }

    /// <summary>True when <paramref name="column"/> of <paramref name="pipeline"/> must not be shown.</summary>
    public bool Withholds(string pipeline, string column)
    {
        if (!_pipelines.TryGetValue(pipeline, out var entry))
        {
            // A pipeline this mask was not built from: nothing is known about it, so nothing of it is shown.
            return true;
        }

        return entry.Marks.Contains(column)
            || (_hide.Count > 0 && ColumnHiding.IsHidden(_hide, [pipeline, entry.Label], column));
    }
}
