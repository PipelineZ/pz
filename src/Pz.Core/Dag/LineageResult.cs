namespace Pz.Core.Dag;

/// <summary>An upstream column as <see cref="ISqlAstReader.AnalyzeLineage"/> sees it: a column of a relation
/// named in the SQL (the staging relation name, spelled as the caller supplied it). <see cref="Column"/> is
/// <c>*</c> when the relation's columns were not supplied and the reference could not be narrowed.</summary>
public sealed record LineageRelationColumn(string Relation, string Column);

/// <summary>One output column of the analysed statement. <see cref="Class"/> is <c>direct</c>, <c>derived</c>,
/// <c>aggregated</c> or <c>opaque</c>; <see cref="Via"/> is <c>window</c> for a window function (class
/// <c>derived</c>); <see cref="OpaqueReason"/> is set exactly when the class is <c>opaque</c>, and <see cref="Inputs"/>
/// is then a conservative superset (every column of every relation in scope).</summary>
public sealed record LineageColumnResult(
    string Name, int Ordinal, string Class, IReadOnlyList<LineageRelationColumn> Inputs,
    string? Via = null, string? OpaqueReason = null);

/// <summary>What <see cref="ISqlAstReader.AnalyzeLineage"/> found. <see cref="Available"/> is false when the SQL is
/// not one statement the analysis can read at all (the default implementation, a parse error, a statement that is
/// not a query); <see cref="Columns"/> is then empty and <see cref="UnavailableReason"/> says why.
/// <see cref="FilterOnly"/> are columns that only decide which rows come out and feed no output column;
/// <see cref="JoinKeys"/> are the columns a join condition or USING list compares.</summary>
public sealed record LineageResult(
    bool Available,
    IReadOnlyList<LineageColumnResult> Columns,
    IReadOnlyList<LineageRelationColumn> FilterOnly,
    IReadOnlyList<LineageRelationColumn> JoinKeys,
    string? UnavailableReason = null)
{
    public static LineageResult Unavailable(string reason) => new(false, [], [], [], reason);

    public static readonly LineageResult NotImplemented = Unavailable("no SQL parser is wired");
}
