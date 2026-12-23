using Pz.Core.Model;

namespace Pz.Core.Dag;

/// <summary>The canonical, user-facing name of a node (<see cref="DagNode.Label"/>): what the author wrote. One place
/// spells it, so the compiler, the selector and every verb that resolves a node agree.
///
/// <list type="bullet">
/// <item>source load: <c>raw.orders</c> (<c>&lt;connection&gt;.&lt;entity&gt;</c>, as <c>source('raw', 'orders')</c>
/// reads)</item>
/// <item>pipeline: <c>orders_enriched</c> (the file stem)</item>
/// <item>sink write: <c>lake.orders_curated</c> (<c>&lt;connection&gt;.&lt;entity&gt;</c>, as <c>sink(...)</c>
/// writes)</item>
/// <item>check: <c>orders_enriched:not_null(id,email)</c>, <c>orders_enriched:row_count</c>, a <c>custom_sql</c>
/// check <c>orders_enriched:&lt;name&gt;</c>; a second check with the same label gets <c>#2</c></item>
/// </list>
///
/// The internal <see cref="DagNode.Name"/> (<c>src_raw__orders</c>, <c>check_orders_enriched_not_null_id_email</c>)
/// stays what run artifacts, retry and staging relations key on, and every verb still accepts it.</summary>
public static class NodeLabels
{
    public static string ForSource(string connection, string entity) => $"{connection}.{entity}";

    public static string ForCheck(string pipeline, CheckDef check)
    {
        ArgumentNullException.ThrowIfNull(check);
        if (check.Type == "custom_sql" && check.Options.TryGetValue("name", out var name) && name is not null)
        {
            return $"{pipeline}:{name}";
        }

        return check.Columns.Count > 0
            ? $"{pipeline}:{check.Type}({string.Join(',', check.Columns)})"
            : $"{pipeline}:{check.Type}";
    }

    /// <summary>The node a user named: an exact <see cref="DagNode.Name"/> first (so every name that worked before
    /// still means the same node), then an exact <see cref="DagNode.Label"/>. Null when neither matches. Only one
    /// pair of nodes can share a label (a source load and a sink write of the same entity); the sink write's name
    /// equals that label, so the name match wins and the source load stays reachable by its own name or by
    /// <c>source:&lt;connection&gt;.&lt;entity&gt;</c>.</summary>
    public static DagNode? Find(IEnumerable<DagNode> nodes, string name)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        var list = nodes as IReadOnlyCollection<DagNode> ?? [.. nodes];
        return list.FirstOrDefault(n => string.Equals(n.Name, name, StringComparison.Ordinal))
            ?? list.FirstOrDefault(n => n.Label is not null && string.Equals(n.Label, name, StringComparison.Ordinal));
    }

    /// <summary>A recorded node (a past run's results) the user named, by the same rule as <see cref="Find"/>: exact
    /// name first, then exact label. <paramref name="label"/> may be null for runs written before labels existed;
    /// for those a <c>&lt;connection&gt;.&lt;entity&gt;</c> name also matches the source load's staging name.</summary>
    public static T? FindRecorded<T>(IEnumerable<T> nodes, string name, Func<T, string> nameOf, Func<T, string?> labelOf)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(nodes);
        var list = nodes as IReadOnlyCollection<T> ?? [.. nodes];
        var byName = list.FirstOrDefault(n => string.Equals(nameOf(n), name, StringComparison.Ordinal));
        if (byName is not null)
        {
            return byName;
        }

        var byLabel = list.FirstOrDefault(n => labelOf(n) is { } l && string.Equals(l, name, StringComparison.Ordinal));
        if (byLabel is not null)
        {
            return byLabel;
        }

        var dot = name.IndexOf('.', StringComparison.Ordinal);
        if (dot <= 0 || dot == name.Length - 1)
        {
            return null;
        }

        var staging = StagingName.ForSourceLoad(name[..dot], name[(dot + 1)..]);
        return list.FirstOrDefault(n => labelOf(n) is null && string.Equals(nameOf(n), staging, StringComparison.Ordinal));
    }
}
