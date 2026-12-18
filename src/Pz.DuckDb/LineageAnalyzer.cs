using System.Text.Json.Nodes;
using Pz.Core.Dag;

namespace Pz.DuckDb;

/// <summary>Walks a <c>json_serialize_sql</c> tree and says, for each output column of the query, which columns of
/// which relations it is computed from. The tree is the only input: SQL text is never sliced or matched.
/// A construct outside the forms below makes the column <c>opaque</c> with a stable reason and a conservative
/// superset of inputs; nothing is guessed.
///
/// Classified: select lists with aliases, qualified and unqualified references (an unqualified name that more than
/// one relation could own is ambiguous, hence opaque), non-recursive CTEs, FROM subqueries, scalar and IN/EXISTS
/// subqueries, every join type with ON or USING, GROUP BY / HAVING / QUALIFY / DISTINCT, window functions, set
/// operations, and stars (with exclude, replace and rename) over relations whose columns the caller supplied.
/// Opaque: recursive CTEs, PIVOT/UNPIVOT, table functions, lateral references, <c>COLUMNS()</c>, lambdas,
/// positional references, functions the catalog does not know (macros, extensions), and a star over a relation with
/// no known column list.</summary>
internal sealed class LineageAnalyzer
{
    private const string Direct = "direct";
    private const string Derived = "derived";
    private const string Aggregated = "aggregated";
    private const string Opaque = "opaque";

    private readonly Dictionary<string, (string Key, IReadOnlyList<string> Columns)> _inputs;
    private readonly IReadOnlySet<string> _aggregates;
    private readonly IReadOnlySet<string> _functions;
    private readonly Func<JsonNode, string> _nameOf;
    private readonly List<Ref> _shaping = [];
    private readonly List<Ref> _joinKeys = [];

    public LineageAnalyzer(
        IReadOnlyDictionary<string, IReadOnlyList<string>> inputColumns, IReadOnlySet<string> functions,
        IReadOnlySet<string> aggregates, Func<JsonNode, string> nameOf)
    {
        _inputs = new Dictionary<string, (string, IReadOnlyList<string>)>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, columns) in inputColumns)
        {
            _inputs[name] = (name, columns);
        }

        _functions = functions;
        _aggregates = aggregates;
        _nameOf = nameOf;
    }

    private readonly record struct Ref(string Relation, string Column);

    private sealed class Col(string name)
    {
        public string Name { get; set; } = name;
        public List<Ref> Inputs { get; } = [];
        public string Class { get; set; } = Direct;
        public string? Via { get; set; }
        public string? OpaqueReason { get; set; }

        public Col Clone(string? name = null)
        {
            var copy = new Col(name ?? Name) { Class = Class, Via = Via, OpaqueReason = OpaqueReason };
            copy.Inputs.AddRange(Inputs);
            return copy;
        }
    }

    /// <summary>A relation in a FROM clause. <see cref="Cols"/> null means its columns are unknown.</summary>
    private sealed class Rel(string alias, string? opaqueReason = null)
    {
        public string Alias { get; set; } = alias;
        public string? BaseName { get; init; }
        public List<Col>? Cols { get; set; }
        public string? OpaqueReason { get; } = opaqueReason;
        public List<Rel> Sources { get; } = [];

        /// <summary>For a relation whose columns are unknown because a star inside it could not be expanded: every
        /// column that star may stand for.</summary>
        public List<Ref> Superset { get; } = [];

        /// <summary>Columns a USING join merged into one: the merged column stands for the name here.</summary>
        public Dictionary<string, Col> Overrides { get; } = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Columns a USING join folded into another relation's: invisible unqualified and to a star.</summary>
        public HashSet<string> Hidden { get; } = new(StringComparer.OrdinalIgnoreCase);

        public Col? Raw(string name) => Cols?.FirstOrDefault(c => Same(c.Name, name));

        public Col? Visible(string name)
        {
            if (Hidden.Contains(name))
            {
                return null;
            }

            return Overrides.TryGetValue(name, out var merged) ? merged : Raw(name);
        }
    }

    private sealed class Scope(Scope? parent, Dictionary<string, Rel> ctes)
    {
        public Scope? Parent { get; } = parent;
        public List<Rel> Rels { get; } = [];
        public Dictionary<string, Rel> Ctes { get; } = ctes;
        public string? Taint { get; set; }

        /// <summary>For the body of a FROM subquery: the FROM clause it sits in. A reference that only a sibling
        /// of that clause could satisfy is a lateral reference, which this does not follow.</summary>
        public Scope? Lateral { get; init; }
    }

    private sealed class Expr
    {
        public List<Ref> Inputs { get; } = [];
        public string? OpaqueReason { get; set; }
        public bool HasAggregate { get; set; }
        public bool HasWindow { get; set; }

        public void Add(IEnumerable<Ref> refs)
        {
            foreach (var r in refs)
            {
                if (!Inputs.Contains(r))
                {
                    Inputs.Add(r);
                }
            }
        }
    }

    public LineageResult Analyze(JsonNode root)
    {
        if (root["statements"] is not JsonArray { Count: 1 } statements || statements[0]?["node"] is not JsonNode node)
        {
            return LineageResult.Unavailable("not exactly one statement");
        }

        var result = Query(node, null, []);
        if (result is null)
        {
            return LineageResult.Unavailable($"unsupported query node {Str(node, "type")}");
        }

        var columns = result.Select((c, i) => new LineageColumnResult(
            c.Name, i, c.Class, Export(c.Inputs), c.Via, c.OpaqueReason)).ToList();
        var outputs = columns.SelectMany(c => c.Inputs).ToHashSet();
        var joinKeys = Export(_joinKeys);
        var filterOnly = Export(_shaping)
            .Where(r => !outputs.Contains(r) && !joinKeys.Contains(r))
            .ToList();
        return new LineageResult(true, columns, filterOnly, joinKeys);
    }

    private static List<LineageRelationColumn> Export(IEnumerable<Ref> refs) =>
        [.. refs.Select(r => new LineageRelationColumn(r.Relation, r.Column)).Distinct()];

    // ---- queries ------------------------------------------------------------------------------------------

    /// <summary>The output columns of a query node, or null when the node kind is not one this reads.</summary>
    private List<Col>? Query(JsonNode node, Scope? outer, Dictionary<string, Rel> ctes, Scope? lateral = null)
    {
        var ownCtes = CteMap(node, outer, ctes);
        return Str(node, "type") switch
        {
            "SELECT_NODE" => Select(node, outer, ownCtes, lateral),
            "SET_OPERATION_NODE" => SetOperation(node, outer, ownCtes),
            _ => null,
        };
    }

    private Dictionary<string, Rel> CteMap(JsonNode node, Scope? outer, Dictionary<string, Rel> ctes)
    {
        if (node["cte_map"]?["map"] is not JsonArray { Count: > 0 } entries)
        {
            return ctes;
        }

        var visible = new Dictionary<string, Rel>(ctes, StringComparer.OrdinalIgnoreCase);
        foreach (var entry in entries)
        {
            var key = Str(entry, "key") ?? "";
            var value = entry?["value"];
            var body = value?["query_node"] ?? value?["query"]?["node"] ?? value?["query"];
            var cols = body is null ? null : Query(body, outer, visible);
            var names = (value?["aliases"] as JsonArray)?.Select(a => a?.GetValue<string>() ?? "").ToList() ?? [];
            visible[key] = cols is null ? new Rel(key, ReasonFor(body)) : FromColumns(key, Rename(cols, names));
        }

        return visible;
    }

    /// <summary>A relation over the output of a query. A star in that output that stood for columns the analysis
    /// could not list makes the relation's own column list unknown: a name looked up in it is not guessed.</summary>
    private static Rel FromColumns(string alias, List<Col> cols)
    {
        if (cols.FirstOrDefault(c => c.Name == "*" && c.Class == Opaque) is not { } star)
        {
            return new Rel(alias) { Cols = cols };
        }

        var rel = new Rel(alias, star.OpaqueReason);
        AddAll(rel.Superset, cols.SelectMany(c => c.Inputs));
        return rel;
    }

    private static string ReasonFor(JsonNode? body) => Str(body, "type") == "RECURSIVE_CTE_NODE"
        ? "recursive_cte"
        : "unsupported_query_node";

    private static List<Col> Rename(List<Col> cols, IReadOnlyList<string> names)
    {
        if (names.Count == 0)
        {
            return cols;
        }

        return [.. cols.Select((c, i) => i < names.Count && names[i].Length > 0 ? c.Clone(names[i]) : c)];
    }

    private List<Col>? SetOperation(JsonNode node, Scope? outer, Dictionary<string, Rel> ctes)
    {
        var branches = new List<JsonNode>();
        if (node["children"] is JsonArray children)
        {
            branches.AddRange(children.OfType<JsonNode>());
        }
        else
        {
            branches.AddRange(new[] { node["left"], node["right"] }.OfType<JsonNode>());
        }

        if (branches.Count == 0)
        {
            return null;
        }

        var results = new List<List<Col>>();
        foreach (var branch in branches)
        {
            if (Query(branch, outer, ctes) is not { } cols)
            {
                return null;
            }

            results.Add(cols);
        }

        var first = results[0];
        if (results.Any(r => r.Count != first.Count))
        {
            return [.. first.Select(c => OpaqueCol(c.Name, "set_operation_arity", results.SelectMany(r => r).SelectMany(x => x.Inputs)))];
        }

        var merged = new List<Col>();
        for (var i = 0; i < first.Count; i++)
        {
            var column = new Col(first[i].Name);
            var parts = results.Select(r => r[i]).ToList();
            foreach (var part in parts)
            {
                AddAll(column.Inputs, part.Inputs);
            }

            if (parts.FirstOrDefault(p => p.OpaqueReason is not null) is { } opaque)
            {
                column.Class = Opaque;
                column.OpaqueReason = opaque.OpaqueReason;
            }
            else if (parts.Select(p => p.Class).Distinct().Count() == 1)
            {
                column.Class = parts[0].Class;
                column.Via = parts.All(p => p.Via == parts[0].Via) ? parts[0].Via : null;
            }
            else
            {
                column.Class = Derived;
            }

            merged.Add(column);
        }

        return merged;
    }

    private List<Col> Select(JsonNode node, Scope? outer, Dictionary<string, Rel> ctes, Scope? lateral)
    {
        var scope = new Scope(outer, ctes) { Lateral = lateral };
        BuildFrom(node["from_table"], scope);

        var output = new List<Col>();
        foreach (var item in node["select_list"] as JsonArray ?? [])
        {
            if (item is null)
            {
                continue;
            }

            if (Str(item, "class") == "STAR")
            {
                output.AddRange(Star(item, scope));
            }
            else
            {
                output.Add(Item(item, scope));
            }
        }

        foreach (var clause in new[] { node["where_clause"], node["having"], node["qualify"] })
        {
            Shape(clause, scope);
        }

        foreach (var group in node["group_expressions"] as JsonArray ?? [])
        {
            Shape(group, scope);
        }

        foreach (var modifier in node["modifiers"] as JsonArray ?? [])
        {
            foreach (var order in modifier?["orders"] as JsonArray ?? [])
            {
                Shape(order?["expression"], scope);
            }

            foreach (var target in modifier?["distinct_on_targets"] as JsonArray ?? [])
            {
                Shape(target, scope);
            }
        }

        return output;
    }

    /// <summary>A column that decides which rows come out. Names that do not resolve (an alias of the select
    /// list, an ordinal) are skipped: they refer to outputs whose inputs are already recorded.</summary>
    private void Shape(JsonNode? expression, Scope scope)
    {
        if (expression is null)
        {
            return;
        }

        var expr = new Expr();
        Eval(expression, scope, expr, lenient: true);
        AddAll(_shaping, expr.Inputs);
    }

    // ---- FROM ---------------------------------------------------------------------------------------------

    private List<Rel> BuildFrom(JsonNode? from, Scope scope)
    {
        var added = new List<Rel>();
        switch (Str(from, "type"))
        {
            case null or "EMPTY":
                break;
            case "BASE_TABLE":
                added.Add(BaseTable(from!, scope));
                break;
            case "SUBQUERY":
                added.Add(FromSubquery(from!, scope));
                break;
            case "JOIN":
                // Each side registers its own relations; only the list is returned, so nothing is added twice.
                return Join(from!, scope);
            case "TABLE_FUNCTION":
                added.Add(new Rel(Str(from, "alias") is { Length: > 0 } fa ? fa : Str(from!["function"], "function_name") ?? "",
                    "table_function"));
                break;
            case "PIVOT":
            {
                var inner = new Scope(scope.Parent, scope.Ctes);
                BuildFrom(from!["source"], inner);
                var pivot = new Rel(Str(from, "alias") ?? "", "pivot");
                pivot.Sources.AddRange(inner.Rels);
                added.Add(pivot);
                break;
            }

            default:
                added.Add(new Rel(Str(from, "alias") ?? "", $"unsupported_from_{Str(from, "type")!.ToLowerInvariant()}"));
                break;
        }

        scope.Rels.AddRange(added);
        return added;
    }

    private Rel BaseTable(JsonNode from, Scope scope)
    {
        var table = Str(from, "table_name") ?? "";
        var alias = Str(from, "alias") is { Length: > 0 } a ? a : table;
        var aliases = (from["column_name_alias"] as JsonArray)?.Select(x => x?.GetValue<string>() ?? "").ToList() ?? [];
        var schema = Str(from, "schema_name") ?? "";

        if (schema.Length == 0 && Find(scope, table) is { } cte)
        {
            var rel = new Rel(alias, cte.OpaqueReason) { BaseName = null };
            rel.Sources.AddRange(cte.Sources);
            rel.Superset.AddRange(cte.Superset);
            rel.Cols = cte.Cols is null ? null : Rename([.. cte.Cols], aliases);
            return rel;
        }

        if (_inputs.TryGetValue(table, out var known))
        {
            var cols = known.Columns.Select(name =>
            {
                var col = new Col(name);
                col.Inputs.Add(new Ref(known.Key, name));
                return col;
            }).ToList();
            return new Rel(alias) { BaseName = known.Key, Cols = Rename(cols, aliases) };
        }

        return new Rel(alias) { BaseName = table, Cols = null };
    }

    private static Rel? Find(Scope scope, string name)
    {
        for (var s = scope; s is not null; s = s.Parent)
        {
            if (s.Ctes.TryGetValue(name, out var rel))
            {
                return rel;
            }
        }

        return null;
    }

    private Rel FromSubquery(JsonNode from, Scope scope)
    {
        var alias = Str(from, "alias") ?? "";
        var aliases = (from["column_name_alias"] as JsonArray)?.Select(x => x?.GetValue<string>() ?? "").ToList() ?? [];
        var body = from["subquery"]?["node"];
        var cols = body is null ? null : Query(body, scope.Parent, scope.Ctes, lateral: scope);
        return cols is null ? new Rel(alias, ReasonFor(body)) : FromColumns(alias, Rename(cols, aliases));
    }

    private List<Rel> Join(JsonNode join, Scope scope)
    {
        var left = BuildFrom(join["left"], scope);
        var right = BuildFrom(join["right"], scope);

        if (join["condition"] is { } condition)
        {
            var expr = new Expr();
            Eval(condition, scope, expr, lenient: true);
            AddAll(_joinKeys, expr.Inputs);
        }

        var natural = Str(join, "ref_type") == "NATURAL";
        var usingNames = (join["using_columns"] as JsonArray)?.Select(x => x?.GetValue<string>() ?? "").ToList() ?? [];
        if (natural)
        {
            if (left.Concat(right).Any(r => r.Cols is null))
            {
                scope.Taint ??= "unbound_natural_join";
            }
            else
            {
                var rightNames = right.SelectMany(r => r.Cols!).Select(c => c.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
                usingNames = [.. left.SelectMany(r => r.Cols!).Select(c => c.Name)
                    .Where(rightNames.Contains).Distinct(StringComparer.OrdinalIgnoreCase)];
            }
        }

        foreach (var name in usingNames)
        {
            var l = left.FirstOrDefault(r => r.Visible(name) is not null);
            var r = right.FirstOrDefault(rel => rel.Visible(name) is not null);
            if (l is null || r is null)
            {
                scope.Taint ??= "unbound_using";
                continue;
            }

            var lc = l.Visible(name)!;
            var rc = r.Visible(name)!;
            var merged = lc.Clone();
            AddAll(merged.Inputs, rc.Inputs);
            if (rc.OpaqueReason is not null)
            {
                merged.Class = Opaque;
                merged.OpaqueReason = rc.OpaqueReason;
            }

            AddAll(_joinKeys, lc.Inputs);
            AddAll(_joinKeys, rc.Inputs);
            l.Overrides[name] = merged;
            r.Hidden.Add(name);
        }

        return [.. left, .. right];
    }

    // ---- select items -------------------------------------------------------------------------------------

    private Col Item(JsonNode item, Scope scope)
    {
        var alias = Str(item, "alias") ?? "";
        if (Str(item, "class") == "COLUMN_REF")
        {
            var found = Resolve(item["column_names"] as JsonArray, scope, out var pathRest, out var failure);
            if (found is not null)
            {
                var bare = found.Clone(alias.Length > 0 ? alias : NameOfRef(item, found, pathRest));
                if (pathRest > 0 && bare.Class == Direct)
                {
                    bare.Class = Derived;
                }

                return bare;
            }

            return OpaqueCol(alias.Length > 0 ? alias : LastName(item), failure!, AllColumns(scope));
        }

        var expr = new Expr();
        Eval(item, scope, expr, lenient: false);
        var name = alias.Length > 0 ? alias : _nameOf(item);
        if (expr.OpaqueReason is not null)
        {
            return OpaqueCol(name, expr.OpaqueReason, expr.Inputs.Concat(AllColumns(scope)));
        }

        var col = new Col(name) { Class = expr.HasWindow ? Derived : expr.HasAggregate ? Aggregated : Derived };
        col.Via = expr.HasWindow ? "window" : null;
        AddAll(col.Inputs, expr.Inputs);
        return col;
    }

    private static string NameOfRef(JsonNode item, Col found, int pathRest) =>
        pathRest > 0 ? LastName(item) : found.Name;

    private static string LastName(JsonNode item) =>
        (item["column_names"] as JsonArray)?.LastOrDefault()?.GetValue<string>() ?? "";

    private IEnumerable<Col> Star(JsonNode star, Scope scope)
    {
        if (star["columns"]?.GetValue<bool>() == true)
        {
            yield return OpaqueCol("*", "columns_expression", AllColumns(scope));
            yield break;
        }

        if (scope.Taint is not null)
        {
            yield return OpaqueCol("*", scope.Taint, AllColumns(scope));
            yield break;
        }

        var relation = Str(star, "relation_name") ?? "";
        var rels = scope.Rels.Where(r => relation.Length == 0 || Same(r.Alias, relation)).ToList();
        if (rels.Count == 0)
        {
            yield return OpaqueCol("*", "unresolved_relation", AllColumns(scope));
            yield break;
        }

        var exclude = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in star["exclude_list"] as JsonArray ?? [])
        {
            exclude.Add(name?.GetValue<string>() ?? "");
        }

        var replace = new Dictionary<string, JsonNode>(StringComparer.OrdinalIgnoreCase);
        foreach (var entry in star["replace_list"] as JsonArray ?? [])
        {
            if (Str(entry, "key") is { } key && entry?["value"] is { } value)
            {
                replace[key] = value;
            }
        }

        var rename = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var entry in star["rename_list"] as JsonArray ?? [])
        {
            if (Str(entry?["key"], "column") is { } key && Str(entry, "value") is { } to)
            {
                rename[key] = to;
            }
        }

        if ((star["qualified_exclude_list"] as JsonArray)?.Count > 0 || star["expr"] is not null)
        {
            yield return OpaqueCol("*", "star_form", AllColumns(scope));
            yield break;
        }

        foreach (var rel in rels)
        {
            if (rel.Cols is null)
            {
                yield return OpaqueCol("*", rel.OpaqueReason ?? "unbound_star",
                    rel.OpaqueReason is null ? [new Ref(rel.BaseName ?? rel.Alias, "*")] : AllColumnsOf(rel));
                continue;
            }

            foreach (var raw in rel.Cols)
            {
                if (rel.Visible(raw.Name) is not { } col || exclude.Contains(col.Name))
                {
                    continue;
                }

                var outName = rename.GetValueOrDefault(col.Name, col.Name);
                if (replace.TryGetValue(col.Name, out var replacement))
                {
                    var expr = new Expr();
                    Eval(replacement, scope, expr, lenient: false);
                    var replaced = expr.OpaqueReason is not null
                        ? OpaqueCol(outName, expr.OpaqueReason, expr.Inputs.Concat(AllColumns(scope)))
                        : new Col(outName) { Class = expr.HasWindow ? Derived : expr.HasAggregate ? Aggregated : Derived, Via = expr.HasWindow ? "window" : null };
                    AddAll(replaced.Inputs, expr.Inputs);
                    yield return replaced;
                    continue;
                }

                yield return col.Clone(outName);
            }
        }
    }

    private static Col OpaqueCol(string name, string reason, IEnumerable<Ref> inputs)
    {
        var col = new Col(name) { Class = Opaque, OpaqueReason = reason };
        AddAll(col.Inputs, inputs);
        return col;
    }

    // ---- expressions --------------------------------------------------------------------------------------

    private void Eval(JsonNode node, Scope scope, Expr acc, bool lenient)
    {
        switch (node)
        {
            case JsonArray array:
                foreach (var child in array)
                {
                    if (child is not null)
                    {
                        Eval(child, scope, acc, lenient);
                    }
                }

                return;
            case JsonObject obj:
                EvalObject(obj, scope, acc, lenient);
                return;
        }
    }

    private void EvalObject(JsonObject obj, Scope scope, Expr acc, bool lenient)
    {
        switch (Str(obj, "class"))
        {
            case "COLUMN_REF":
            {
                var found = Resolve(obj["column_names"] as JsonArray, scope, out _, out var failure);
                if (found is null)
                {
                    if (!lenient)
                    {
                        acc.OpaqueReason ??= failure;
                    }

                    return;
                }

                acc.Add(found.Inputs);
                if (found.OpaqueReason is not null && !lenient)
                {
                    acc.OpaqueReason ??= found.OpaqueReason;
                }

                return;
            }

            case "POSITIONAL_REFERENCE":
                acc.OpaqueReason ??= "positional_reference";
                return;
            case "LAMBDA":
                acc.OpaqueReason ??= "lambda_expression";
                return;
            case "STAR":
                if (obj["columns"]?.GetValue<bool>() == true)
                {
                    acc.OpaqueReason ??= "columns_expression";
                }

                return;
            case "SUBQUERY":
                Subquery(obj, scope, acc, lenient);
                return;
            case "WINDOW":
                acc.HasWindow = true;
                break;
            case "FUNCTION":
                Function(obj, acc);
                break;
        }

        foreach (var (_, value) in obj)
        {
            if (value is not null)
            {
                Eval(value, scope, acc, lenient);
            }
        }
    }

    private void Function(JsonObject function, Expr acc)
    {
        var name = Str(function, "function_name") ?? "";
        var isOperator = function["is_operator"]?.GetValue<bool>() == true;
        var qualified = (Str(function, "schema") ?? "").Length > 0 || (Str(function, "catalog") ?? "").Length > 0;
        if (!isOperator && (qualified || !_functions.Contains(name)))
        {
            acc.OpaqueReason ??= "unknown_function";
        }

        if (!isOperator && _aggregates.Contains(name))
        {
            acc.HasAggregate = true;
        }
    }

    private void Subquery(JsonObject subquery, Scope scope, Expr acc, bool lenient)
    {
        if (subquery["child"] is { } child)
        {
            Eval(child, scope, acc, lenient);
        }

        var body = subquery["subquery"]?["node"];
        var cols = body is null ? null : Query(body, scope, scope.Ctes);
        if (cols is null)
        {
            acc.OpaqueReason ??= ReasonFor(body);
            return;
        }

        foreach (var col in cols)
        {
            acc.Add(col.Inputs);
            if (col.OpaqueReason is not null && !lenient)
            {
                acc.OpaqueReason ??= col.OpaqueReason;
            }
        }
    }

    // ---- name resolution ----------------------------------------------------------------------------------

    /// <summary>Resolves a column reference to the column it names, or null with the reason it cannot be told.
    /// <paramref name="pathRest"/> counts trailing struct-field names (<c>a.b</c> reads field b of column a).</summary>
    private static Col? Resolve(JsonArray? names, Scope scope, out int pathRest, out string? failure)
    {
        pathRest = 0;
        failure = "unresolved_column";
        var parts = names?.Select(n => n?.GetValue<string>() ?? "").ToList() ?? [];
        if (parts.Count == 0)
        {
            return null;
        }

        for (var s = scope; s is not null; s = s.Parent)
        {
            if (s.Taint is not null)
            {
                failure = s.Taint;
                return null;
            }

            if (parts.Count >= 2 && s.Lateral is { } lateral && s.Rels.All(r => !Same(r.Alias, parts[0]))
                && lateral.Rels.Any(r => Same(r.Alias, parts[0])))
            {
                failure = "lateral_reference";
                return null;
            }

            if (parts.Count >= 2 && s.Rels.FirstOrDefault(r => Same(r.Alias, parts[0])) is { } rel)
            {
                pathRest = parts.Count - 2;
                if (rel.OpaqueReason is not null)
                {
                    failure = rel.OpaqueReason;
                    return null;
                }

                if (rel.Cols is null)
                {
                    return Unbound(rel, parts[1]);
                }

                var raw = rel.Raw(parts[1]);
                if (raw is null)
                {
                    failure = "unresolved_column";
                    return null;
                }

                return raw;
            }
        }

        // Not qualified by a relation: the first name is a column, the rest struct fields.
        for (var s = scope; s is not null; s = s.Parent)
        {
            var outcome = Unqualified(s, parts[0], out var col, out failure);
            if (outcome == Lookup.Found)
            {
                pathRest = parts.Count - 1;
                return col;
            }

            if (outcome == Lookup.Failed)
            {
                return null;
            }
        }

        failure = "unresolved_column";
        return null;
    }

    private enum Lookup
    {
        Found,
        NotHere,
        Failed,
    }

    private static Lookup Unqualified(Scope scope, string name, out Col? col, out string? failure)
    {
        col = null;
        failure = null;
        if (scope.Taint is not null)
        {
            failure = scope.Taint;
            return Lookup.Failed;
        }

        var owners = scope.Rels.Where(r => r.Visible(name) is not null).ToList();
        var unknown = scope.Rels.Where(r => r.Cols is null).ToList();
        if (owners.Count == 1 && unknown.Count == 0)
        {
            col = owners[0].Visible(name);
            return Lookup.Found;
        }

        if (owners.Count == 0 && unknown.Count == 0)
        {
            return Lookup.NotHere;
        }

        if (owners.Count == 0 && unknown.Count == 1)
        {
            if (unknown[0].OpaqueReason is { } reason)
            {
                failure = reason;
                return Lookup.Failed;
            }

            col = Unbound(unknown[0], name);
            return Lookup.Found;
        }

        failure = "ambiguous_column";
        return Lookup.Failed;
    }

    /// <summary>A column of a relation whose column list is unknown: taken at its word, as written.</summary>
    private static Col Unbound(Rel rel, string name)
    {
        var col = new Col(name);
        col.Inputs.Add(new Ref(rel.BaseName ?? rel.Alias, name));
        return col;
    }

    /// <summary>The conservative superset an opaque column reports: every column of every relation in scope.</summary>
    private static List<Ref> AllColumns(Scope scope)
    {
        var all = new List<Ref>();
        foreach (var rel in scope.Rels.Concat(scope.Lateral?.Rels ?? []))
        {
            AddAll(all, AllColumnsOf(rel));
        }

        return all;
    }

    private static List<Ref> AllColumnsOf(Rel rel)
    {
        var all = new List<Ref>();
        if (rel.Cols is not null)
        {
            foreach (var col in rel.Cols)
            {
                AddAll(all, col.Inputs);
            }
        }
        else if (rel.Superset.Count > 0)
        {
            AddAll(all, rel.Superset);
        }
        else if (rel.Sources.Count > 0)
        {
            foreach (var source in rel.Sources)
            {
                AddAll(all, AllColumnsOf(source));
            }
        }
        else if (rel.OpaqueReason is null)
        {
            all.Add(new Ref(rel.BaseName ?? rel.Alias, "*"));
        }

        return all;
    }

    private static void AddAll(List<Ref> target, IEnumerable<Ref> refs)
    {
        foreach (var r in refs)
        {
            if (!target.Contains(r))
            {
                target.Add(r);
            }
        }
    }

    private static bool Same(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static string? Str(JsonNode? node, string key) =>
        (node as JsonObject)?[key] is JsonValue v && v.TryGetValue(out string? s) ? s : null;
}
