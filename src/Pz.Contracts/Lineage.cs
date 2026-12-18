using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>How an output column relates to its inputs. The wire values of <see cref="LineageColumn.Class"/>.</summary>
public static class LineageClasses
{
    /// <summary>A bare column reference, possibly aliased.</summary>
    public const string Direct = "direct";

    /// <summary>A scalar expression, CASE, function, cast or window function over its inputs; constants have none.</summary>
    public const string Derived = "derived";

    /// <summary>An expression containing an aggregate.</summary>
    public const string Aggregated = "aggregated";

    /// <summary>A construct the analysis does not classify. Its inputs are a conservative superset (every column of
    /// every relation in scope), never a guess; <see cref="LineageColumn.OpaqueReason"/> says why.</summary>
    public const string Opaque = "opaque";
}

/// <summary>Where the edges of a column come from: <see cref="Output"/> edges feed a column's value, the others
/// shape which rows a node produces.</summary>
public static class LineageRoles
{
    public const string Output = "output";
    public const string Filter = "filter";
    public const string Join = "join";
}

/// <summary>Column-level lineage of one node: for each output column, the upstream columns it is computed from.
/// Analysis only: set by <c>PzHost.AnalyzeAsync</c> when output schemas are bound, null in a manifest file.
/// Keys are append-only.</summary>
public sealed record NodeLineage
{
    /// <summary>The node's output columns in output order.</summary>
    [JsonPropertyName("columns")] public IReadOnlyList<LineageColumn> Columns { get; init; } = [];

    /// <summary>Columns that only decide which rows come out (WHERE, HAVING, QUALIFY, GROUP BY, ORDER BY, PARTITION
    /// BY) and feed no output column. Changing one changes the row count, not a value.</summary>
    [JsonPropertyName("filterOnly")] public IReadOnlyList<LineageInput> FilterOnly { get; init; } = [];

    /// <summary>Columns a JOIN condition or USING list compares.</summary>
    [JsonPropertyName("joinKeys")] public IReadOnlyList<LineageInput> JoinKeys { get; init; } = [];
}

/// <summary>One output column. <see cref="Class"/> is one of <see cref="LineageClasses"/>. <see cref="Via"/> is
/// <c>window</c> for a window function, which is class <c>derived</c>.</summary>
public sealed record LineageColumn
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("ordinal")] public int Ordinal { get; init; }
    [JsonPropertyName("class")] public string Class { get; init; } = LineageClasses.Direct;
    [JsonPropertyName("inputs")] public IReadOnlyList<LineageInput> Inputs { get; init; } = [];
    [JsonPropertyName("via")] public string? Via { get; init; }
    [JsonPropertyName("opaqueReason")] public string? OpaqueReason { get; init; }
}

/// <summary>An upstream column: <see cref="Node"/> is the id of the node that produces it (null when the relation
/// is not a node of this project), <see cref="Relation"/> its staging relation name, <see cref="Column"/> the
/// column, or <c>*</c> when the relation's columns are not known.</summary>
public sealed record LineageInput
{
    [JsonPropertyName("node")] public string? Node { get; init; }
    [JsonPropertyName("relation")] public string Relation { get; init; } = "";
    [JsonPropertyName("column")] public string Column { get; init; } = "";
}

/// <summary>One edge of the column graph, from an upstream column to the column (or, for the
/// <see cref="LineageRoles.Filter"/> and <see cref="LineageRoles.Join"/> roles, the node) it shapes.
/// <see cref="Depth"/> counts hops from the starting point, 1 for the nearest.</summary>
public sealed record LineageEdge
{
    [JsonPropertyName("fromNode")] public string FromNode { get; init; } = "";
    [JsonPropertyName("fromColumn")] public string FromColumn { get; init; } = "";
    [JsonPropertyName("toNode")] public string ToNode { get; init; } = "";
    [JsonPropertyName("toColumn")] public string? ToColumn { get; init; }
    [JsonPropertyName("role")] public string Role { get; init; } = LineageRoles.Output;
    [JsonPropertyName("class")] public string? Class { get; init; }
    [JsonPropertyName("via")] public string? Via { get; init; }
    [JsonPropertyName("opaqueReason")] public string? OpaqueReason { get; init; }
    [JsonPropertyName("depth")] public int Depth { get; init; }
}

/// <summary>Which way a lineage walk goes.</summary>
public enum LineageDirection
{
    Upstream,
    Downstream,
    Both,
}

/// <summary>The edges reached from one starting point, in the order the walk found them: by depth, then by the
/// manifest's node order, then by column ordinal, so the same manifest always yields the same bytes.</summary>
public sealed record LineageSlice
{
    [JsonPropertyName("node")] public string Node { get; init; } = "";
    [JsonPropertyName("column")] public string? Column { get; init; }
    [JsonPropertyName("direction")] public string Direction { get; init; } = "upstream";
    [JsonPropertyName("edges")] public IReadOnlyList<LineageEdge> Edges { get; init; } = [];
}
