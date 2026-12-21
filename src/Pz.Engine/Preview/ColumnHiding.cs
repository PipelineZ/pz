using Pz.Core.Policy;

namespace Pz.Engine.Preview;

/// <summary>policy.yml <c>hide_columns</c>: <c>entity.column</c> globs never shown to an actor. A source node is named
/// <c>src_&lt;connection&gt;__&lt;entity&gt;</c>, so a glob is matched against that node name, the bare entity and
/// <c>&lt;connection&gt;.&lt;entity&gt;</c> (the node's canonical name); a pipeline matches by its node name. Callers
/// pass the internal node name, never a label the user typed.</summary>
public static class ColumnHiding
{
    /// <summary>True when any of <paramref name="globs"/> hides <paramref name="column"/> of <paramref name="node"/>.</summary>
    public static bool IsHidden(IReadOnlyList<string> globs, string node, string column)
    {
        if (globs.Count == 0)
        {
            return false;
        }

        var at = node.StartsWith("src_", StringComparison.Ordinal) ? node.IndexOf("__", StringComparison.Ordinal) : -1;
        var entity = at > 0 ? node[(at + 2)..] : null;
        var connection = at > 4 ? node[4..at] : null;
        return PolicyGlob.IsMatchAny(globs, $"{node}.{column}") ||
            (entity is not null && PolicyGlob.IsMatchAny(globs, $"{entity}.{column}")) ||
            (entity is not null && connection is not null && PolicyGlob.IsMatchAny(globs, $"{connection}.{entity}.{column}"));
    }
}
