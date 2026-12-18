namespace Pz.Core.Fmt;

/// <summary>Which kind of YAML file a formatter pass is looking at; it decides which mappings are ordered by which table.</summary>
public enum FmtFileKind
{
    /// <summary><c>connections.yml</c>: connections, and the entities each declares.</summary>
    Connections,

    /// <summary>A pipeline sidecar, <c>pipelines/configs/*.yml</c>.</summary>
    Sidecar,
}

/// <summary>The house order of the keys <c>pz fmt</c> normalises, one table per kind of mapping. A table lists the keys
/// that lead; what is not in it follows by the rule of its scope (connection keys alphabetically between the leading
/// and the structural keys, every other scope in the order the author wrote them). Only the order of a mapping's own
/// keys is ever touched: lists, column contracts and the options inside a <c>read:</c>/<c>write:</c> block keep
/// theirs, because there the order carries meaning.</summary>
public static class HouseKeyOrder
{
    /// <summary>A connection's identity and location, first.</summary>
    public static readonly IReadOnlyList<string> ConnectionLeading = ["connector", "description", "owner", "root", "path"];

    /// <summary>A connection's structural blocks, last: the pz-owned keys that are not connector options.</summary>
    public static readonly IReadOnlyList<string> ConnectionTrailing =
        ["allow_unsigned_extensions", "max_concurrency", "rate_limit", "retry", "entities"];

    public static readonly IReadOnlyList<string> Entity = ["description", "owner", "path", "columns", "read", "write"];

    public static readonly IReadOnlyList<string> Sidecar =
        ["pipeline", "description", "owner", "materialization", "strategy", "tags", "columns", "profile", "checks"];

    /// <summary>The keys of one connection mapping in house order.</summary>
    public static IReadOnlyList<string> OrderConnection(IReadOnlyList<string> keys) =>
        [.. keys
            .OrderBy(Group)
            .ThenBy(k => Group(k) == 0 ? IndexOf(ConnectionLeading, k) : Group(k) == 2 ? IndexOf(ConnectionTrailing, k) : 0)
            .ThenBy(k => Group(k) == 1 ? k : "", StringComparer.Ordinal)];

    /// <summary>The keys of one entity mapping in house order.</summary>
    public static IReadOnlyList<string> OrderEntity(IReadOnlyList<string> keys) => Known(keys, Entity);

    /// <summary>The keys of a sidecar's root mapping in house order.</summary>
    public static IReadOnlyList<string> OrderSidecar(IReadOnlyList<string> keys) => Known(keys, Sidecar);

    private static int Group(string key) =>
        ConnectionLeading.Contains(key) ? 0 : ConnectionTrailing.Contains(key) ? 2 : 1;

    private static int IndexOf(IReadOnlyList<string> table, string key)
    {
        for (var i = 0; i < table.Count; i++)
        {
            if (string.Equals(table[i], key, StringComparison.Ordinal))
            {
                return i;
            }
        }

        return int.MaxValue;
    }

    /// <summary>Known keys in table order, then the rest in their given (relative) order.</summary>
    private static IReadOnlyList<string> Known(IReadOnlyList<string> keys, IReadOnlyList<string> table) =>
        [.. keys
            .Select((k, i) => (Key: k, Index: i))
            .OrderBy(x => IndexOf(table, x.Key))
            .ThenBy(x => x.Index)
            .Select(x => x.Key)];
}
