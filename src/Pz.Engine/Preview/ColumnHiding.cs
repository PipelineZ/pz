using Pz.Core.Policy;

namespace Pz.Engine.Preview;

/// <summary>policy.yml <c>hide_columns</c>: <c>entity.column</c> globs never shown to an actor. A source node is named
/// <c>src_&lt;connection&gt;__&lt;entity&gt;</c>, so a glob is matched against both that node name and the bare entity;
/// a pipeline matches by its node name.</summary>
public static class ColumnHiding
{
    /// <summary>True when any of <paramref name="globs"/> hides <paramref name="column"/> of <paramref name="node"/>.</summary>
    public static bool IsHidden(IReadOnlyList<string> globs, string node, string column)
    {
        if (globs.Count == 0)
        {
            return false;
        }

        var entity = node.StartsWith("src_", StringComparison.Ordinal) && node.IndexOf("__", StringComparison.Ordinal) is var at and > 0
            ? node[(at + 2)..]
            : null;
        return PolicyGlob.IsMatchAny(globs, $"{node}.{column}") ||
            (entity is not null && PolicyGlob.IsMatchAny(globs, $"{entity}.{column}"));
    }
}
