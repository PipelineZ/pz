using Pz.Core.Policy;

namespace Pz.Engine.Preview;

/// <summary>policy.yml <c>hide_columns</c>: <c>entity.column</c> globs never shown to an actor. A relation has several
/// names: its internal node name (<c>src_&lt;connection&gt;__&lt;folded entity&gt;</c> for a source, the pipeline name
/// for a pipeline), its canonical name (<c>&lt;connection&gt;.&lt;entity&gt;</c>, unfolded) and any label a user may
/// type. A column is hidden when ANY rule matches ANY of them as written, or when the rule and <c>name.column</c>, both
/// folded the way <see cref="Pz.Core.Dag.StagingName"/> folds an entity (every character outside <c>[A-Za-z0-9_*]</c>
/// becomes <c>_</c>), match: a rule written against the unfolded name still hides a run indexed before the canonical
/// name was stored, and a <c>*</c> may span the relation/column boundary. Hiding too much is the safe side: folded,
/// <c>.</c>, <c>/</c> and <c>-</c> are equivalent to <c>_</c>, so <c>orders.*</c> also hides every column of
/// <c>orders_daily</c>.</summary>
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

        // Each rule also compared wholly folded against the wholly folded `name.column`, so `crm.dbo.orders.email` matches
        // the relation `src_crm__dbo_orders` and a `*` may span the relation/column boundary (`erp.dbo.*`).
        var folded = globs.Select(Fold).ToList();
        foreach (var candidate in Candidates(names))
        {
            var text = $"{candidate}.{column}";
            var foldedText = Fold(text);
            for (var i = 0; i < globs.Count; i++)
            {
                if (PolicyGlob.IsMatch(globs[i], text) || PolicyGlob.IsMatch(folded[i], foldedText))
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
                // Lower case too: DuckDB identifiers are case-insensitive, so `orders.email` hides `Orders.Email`.
                span[i] = char.IsAsciiLetterOrDigit(c) ? char.ToLowerInvariant(c) : c is '_' or '*' ? c : '_';
            }
        });
}
