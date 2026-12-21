using Pz.Core.Policy;

namespace Pz.Engine.Preview;

/// <summary>policy.yml <c>hide_columns</c>: <c>entity.column</c> globs never shown to an actor. A relation has several
/// names: its internal node name (<c>src_&lt;connection&gt;__&lt;folded entity&gt;</c> for a source, the pipeline name
/// for a pipeline), its canonical name (<c>&lt;connection&gt;.&lt;entity&gt;</c>, unfolded) and any label a user may
/// type. A column is hidden when ANY rule matches ANY of them, as written, or with the rule's relation part (before its last
/// dot) and the name both folded the way <see cref="Pz.Core.Dag.StagingName"/> folds an entity (every character
/// outside <c>[A-Za-z0-9_*]</c> becomes <c>_</c>), so a rule written against the unfolded name still hides a run indexed
/// before the canonical name was stored. Hiding too much is the safe side: in a relation name, folding makes
/// <c>.</c>, <c>/</c> and <c>-</c> equivalent to <c>_</c>.</summary>
public static class ColumnHiding
{
    /// <summary>True when any of <paramref name="globs"/> hides <paramref name="column"/> of the node named
    /// <paramref name="node"/>.</summary>
    public static bool IsHidden(IReadOnlyList<string> globs, string node, string column) =>
        IsHidden(globs, [node], column);

    /// <summary>True when any of <paramref name="globs"/> hides <paramref name="column"/> of a relation known by any of
    /// <paramref name="names"/>.</summary>
    public static bool IsHidden(IReadOnlyList<string> globs, IEnumerable<string?> names, string column)
    {
        ArgumentNullException.ThrowIfNull(globs);
        ArgumentNullException.ThrowIfNull(names);
        if (globs.Count == 0)
        {
            return false;
        }

        // A rule's relation part (before its last dot) folded the way the staging name is, so `crm.dbo.orders.email`
        // still matches the relation `src_crm__dbo_orders`; the column part is compared as written.
        var folded = globs.Select(g => g.LastIndexOf('.') is var dot and > 0 ? (Fold(g[..dot]), g[(dot + 1)..]) : ((string, string)?)null).ToList();
        foreach (var candidate in Candidates(names))
        {
            var text = $"{candidate}.{column}";
            var foldedCandidate = Fold(candidate);
            for (var i = 0; i < globs.Count; i++)
            {
                if (PolicyGlob.IsMatch(globs[i], text) ||
                    (folded[i] is var (relation, col) && PolicyGlob.IsMatch(relation, foldedCandidate) && PolicyGlob.IsMatch(col, column)))
                {
                    return true;
                }
            }
        }

        return false;
    }

    /// <summary>Every name and, for an internal source name, every (connection, entity) split of it: a connection name
    /// may end in <c>_</c> and a folded entity may hold <c>__</c>, so the split point is ambiguous and all are tried.</summary>
    private static HashSet<string> Candidates(IEnumerable<string?> names)
    {
        var candidates = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            if (string.IsNullOrEmpty(name))
            {
                continue;
            }

            candidates.Add(name);
            if (!name.StartsWith("src_", StringComparison.Ordinal))
            {
                continue;
            }

            var rest = name[4..];
            for (var at = rest.IndexOf("__", StringComparison.Ordinal); at >= 0;
                at = rest.IndexOf("__", at + 1, StringComparison.Ordinal))
            {
                var connection = rest[..at];
                var entity = rest[(at + 2)..];
                if (connection.Length > 0 && entity.Length > 0)
                {
                    candidates.Add(entity);
                    candidates.Add($"{connection}.{entity}");
                }
            }
        }

        return candidates;
    }

    private static string Fold(string text) =>
        string.Create(text.Length, text, static (span, source) =>
        {
            for (var i = 0; i < source.Length; i++)
            {
                var c = source[i];
                span[i] = char.IsAsciiLetterOrDigit(c) || c is '_' or '*' ? c : '_';
            }
        });
}
