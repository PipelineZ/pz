using Pz.Core.Model;
using Pz.Core.Dag;
using Pz.Engine.Preview;

namespace Pz.Engine.Checks;

/// <summary>Which values a failing check may show in its sample. A sample ends up in run_results.json, the NDJSON
/// events and what MCP returns, so it follows the strictest reader: every redacted and every pii column is withheld,
/// whoever ran the project, and so is every column a <c>hide_columns</c> glob of the environment matches, for either
/// actor. While the project withholds anything, a sample shows only the columns the check names directly that are
/// top-level, of a scalar type and not withheld (see <see cref="WithholdsReference"/>); a <c>custom_sql</c> check's
/// columns are whatever its SQL names them, so its sample is dropped.</summary>
public sealed class CheckSampleMask
{
    private readonly Dictionary<string, (HashSet<string> Marks, string? Label)> _pipelines = new(StringComparer.Ordinal);
    private readonly IReadOnlyList<string> _hide;
    private readonly HashSet<string> _projectMarks;

    /// <param name="projectMarks">Every column name marked redact or pii anywhere in the project (ephemeral pipelines,
    /// entities and reads included): withheld in every pipeline's sample, since a marked column can pass through a
    /// pipeline that does not mark it again.</param>
    public CheckSampleMask(IEnumerable<DagNode> nodes, IReadOnlyList<string>? hide, IEnumerable<string>? projectMarks = null)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        _hide = hide ?? [];
        _projectMarks = new HashSet<string>(projectMarks ?? [], StringComparer.OrdinalIgnoreCase);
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

        WithholdsAnything = anyMarks || _hide.Count > 0 || _projectMarks.Count > 0;
    }

    /// <summary>True when any node has a redacted or pii column, or any column could be hidden by policy.</summary>
    public bool WithholdsAnything { get; }

    /// <summary>True when a check's column reference as written (<c>email</c>, <c>p.email</c>, <c>email.domain</c>,
    /// <c>"Email"</c>) must not be shown. <paramref name="root"/> is the staging column it resolves to (after an optional
    /// <c>staging</c>, pipeline-name or label qualifier), or null when it resolves to none; matching ignores case, as
    /// DuckDB does for identifiers, quoted or not. <paramref name="columns"/> maps each column to its DuckDB type.
    ///
    /// An unresolved reference is always withheld. While the project withholds anything, a reference is shown only when
    /// it names a top-level column directly (no field path after it), the column's type is on <see cref="IsScalar"/>'s
    /// allowlist, and neither the column, the full path nor any segment is withheld under any of its names.</summary>
    public bool WithholdsReference(string pipeline, string reference, IReadOnlyDictionary<string, string> columns, out string? root)
    {
        ArgumentNullException.ThrowIfNull(reference);
        ArgumentNullException.ThrowIfNull(columns);
        root = null;
        var segments = reference.Split('.').Select(Unquote).ToList();
        if (segments.Count == 0 || segments.Any(s => s.Length == 0))
        {
            return true;
        }

        var label = _pipelines.TryGetValue(pipeline, out var entry) ? entry.Label : null;
        var rootIndex = -1;
        for (var i = 0; i < segments.Count; i++)
        {
            if (columns.Keys.FirstOrDefault(c => string.Equals(c, segments[i], StringComparison.OrdinalIgnoreCase)) is { } column)
            {
                root = column;
                rootIndex = i;
                break;
            }

            // Only a relation qualifier may stand before the column: `staging`, the pipeline's name or its label.
            if (!IsQualifier(segments[i], pipeline, label))
            {
                break;
            }
        }

        if (root is null)
        {
            return true;
        }

        var withheld = Withholds(pipeline, root)
            || Withholds(pipeline, string.Join('.', segments))
            || segments.Any(s => Withholds(pipeline, s));
        return withheld || (WithholdsAnything
            && (rootIndex != segments.Count - 1 || !IsScalar(columns.TryGetValue(root, out var type) ? type : null)));
    }

    /// <summary>The DuckDB types whose value a check sample may show while the project withholds anything: integers,
    /// DECIMAL, FLOAT/DOUBLE, VARCHAR, BOOLEAN, DATE, TIME, TIMESTAMP variants, INTERVAL and UUID. Anything else (JSON,
    /// BLOB, BIT, nested, enum, an unknown or empty type) can carry a withheld value under another name, so it is
    /// not shown.</summary>
    public static bool IsScalar(string? type)
    {
        if (string.IsNullOrWhiteSpace(type))
        {
            return false;
        }

        var t = type.Trim().ToUpperInvariant();
        return ScalarTypes.Contains(t)
            || (t.StartsWith("DECIMAL(", StringComparison.Ordinal) && t.EndsWith(')') && t.IndexOfAny(['[', ' ']) < 0);
    }

    private static readonly HashSet<string> ScalarTypes = new(StringComparer.Ordinal)
    {
        "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT",
        "DECIMAL", "FLOAT", "DOUBLE", "VARCHAR", "BOOLEAN", "DATE", "TIME", "TIME WITH TIME ZONE", "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS", "INTERVAL", "UUID",
    };

    private static bool IsQualifier(string segment, string pipeline, string? label) =>
        string.Equals(segment, "staging", StringComparison.OrdinalIgnoreCase)
        || string.Equals(segment, pipeline, StringComparison.OrdinalIgnoreCase)
        || (label is not null && string.Equals(segment, label, StringComparison.OrdinalIgnoreCase));

    /// <summary>One identifier segment without its surrounding double quotes, embedded doubled quotes undone.</summary>
    private static string Unquote(string segment)
    {
        var trimmed = segment.Trim();
        return trimmed.Length >= 2 && trimmed[0] == '"' && trimmed[^1] == '"'
            ? trimmed[1..^1].Replace("\"\"", "\"", StringComparison.Ordinal)
            : trimmed;
    }

    /// <summary>True when a <c>hide_columns</c> rule (any environment, either actor) hides <paramref name="column"/> of a
    /// node known by any of <paramref name="names"/>: what a run records for anyone to read later (a profile) leaves
    /// its values out.</summary>
    public bool HiddenByPolicy(IEnumerable<string?> names, string column) =>
        _hide.Count > 0 && ColumnHiding.IsHidden(_hide, names, column);

    /// <summary>True when a value of <paramref name="column"/> on a node known by any of <paramref name="names"/> (a source
    /// load, whose columns are not a pipeline's) must not be recorded: the column is marked redact or pii anywhere in the
    /// project, or a <c>hide_columns</c> rule of any environment or actor hides it.</summary>
    public bool WithholdsValueOf(string column, IEnumerable<string?> names)
    {
        ArgumentNullException.ThrowIfNull(column);
        ArgumentNullException.ThrowIfNull(names);
        return _projectMarks.Contains(column) || HiddenByPolicy(names, column);
    }

    /// <summary>True when <paramref name="column"/> of <paramref name="pipeline"/> must not be shown.</summary>
    public bool Withholds(string pipeline, string column)
    {
        if (!_pipelines.TryGetValue(pipeline, out var entry))
        {
            // A pipeline this mask was not built from: nothing is known about it, so nothing of it is shown.
            return true;
        }

        return entry.Marks.Contains(column)
            || _projectMarks.Contains(column)
            || (_hide.Count > 0 && ColumnHiding.IsHidden(_hide, [pipeline, entry.Label], column));
    }
}
