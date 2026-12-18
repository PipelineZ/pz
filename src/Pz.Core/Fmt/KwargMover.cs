using System.Globalization;
using System.Text.RegularExpressions;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using YamlDotNet.RepresentationModel;

namespace Pz.Core.Fmt;

/// <summary>What <see cref="KwargMover.Plan"/> decided: the texts of the files it changed (project-relative path to new
/// text), what it moved and what it left at the call, each with the reason.</summary>
public sealed record KwargMoveResult(
    IReadOnlyDictionary<string, string> Changed, IReadOnlyList<string> Moved, IReadOnlyList<string> Kept);

/// <summary>Moves the options of a <c>source()</c>/<c>sink()</c> call into the entity's <c>read:</c>/<c>write:</c> block
/// in connections.yml, the house form for options that do not depend on the call. A call moves only when the move is a
/// pure relocation of one declaration: every option is a constant (no variable, no function), no option looks like a
/// credential, the entity is reached by exactly one call, the options all follow the call's positional arguments, and
/// connections.yml has a block-style place to put them. A call that fails any of these stays as written, with the reason
/// reported. Edits are plain text insertions and deletions; nothing is re-emitted.</summary>
public static partial class KwargMover
{
    [GeneratedRegex("secret|token|passw|credential|api_?key|access_?key|private|auth|sas|connection_?string|bearer|cert",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SecretLike();

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_./-]*$")]
    private static partial Regex PlainScalar();

    [GeneratedRegex("^[A-Za-z_][A-Za-z0-9_]*$")]
    private static partial Regex PlainKey();

    private static readonly HashSet<string> Reserved = new(StringComparer.OrdinalIgnoreCase)
    {
        "true", "false", "yes", "no", "on", "off", "y", "n", "null", "nan", "inf",
    };

    /// <param name="connections">The compiled project's connections: where each is declared.</param>
    /// <param name="files">The files in scope, project-relative path to text; a move needs both the file with the call and
    /// the file that declares its connection in here.</param>
    public static KwargMoveResult Plan(
        IReadOnlyList<CallSite> sites, IReadOnlyList<ConnectionDef> connections, IReadOnlyDictionary<string, string> files)
    {
        var texts = new Dictionary<string, string>(files, StringComparer.Ordinal);
        var sqlEdits = new Dictionary<string, List<PzEdit>>(StringComparer.Ordinal);
        var moved = new List<string>();
        var kept = new List<string>();

        foreach (var group in sites
            .GroupBy(s => (s.Function, s.Connection, s.Entity))
            .OrderBy(g => g.Key.Connection, StringComparer.Ordinal)
            .ThenBy(g => g.Key.Entity, StringComparer.Ordinal)
            .ThenBy(g => g.Key.Function, StringComparer.Ordinal))
        {
            if (!group.Any(s => s.Kwargs.Count > 0))
            {
                continue;
            }

            var site = group.First(s => s.Kwargs.Count > 0);
            var label = $"{site.Function}('{site.Connection}', '{site.Entity}') in {site.File}";
            if (group.Count() > 1)
            {
                kept.Add($"{label}: kept: SQL-local, the entity is reached by {group.Count()} calls and a block would apply to all of them");
                continue;
            }

            if (Refusal(site, connections, texts) is { } refusal)
            {
                kept.Add($"{label}: kept: {refusal}");
                continue;
            }

            var connection = connections.First(c => c.Name == site.Connection);
            var direction = site.Function == "source" ? "read" : "write";
            var options = site.Kwargs.Select(k => new KeyValuePair<string, object?>(k.Name, k.Literal!.Value)).ToList();
            var inserted = Insert(texts[connection.FilePath], site.Connection, site.Entity, direction, options, out var why);
            if (inserted is null)
            {
                kept.Add($"{label}: kept: {why}");
                continue;
            }

            texts[connection.FilePath] = inserted;
            var lastPositional = site.Positional[^1].End;
            var lastKwarg = site.Kwargs[^1].Range.End;
            if (!sqlEdits.TryGetValue(site.File, out var list))
            {
                sqlEdits[site.File] = list = [];
            }

            list.Add(new PzEdit(site.File, new PzSpan(lastPositional, lastKwarg), ""));
            moved.Add($"{label}: moved {string.Join(", ", site.Kwargs.Select(k => k.Name))} to {connection.FilePath} " +
                $"({site.Connection}.entities.{site.Entity}.{direction})");
        }

        foreach (var (file, edits) in sqlEdits)
        {
            texts[file] = PzText.Apply(texts[file], edits) ?? throw new InvalidOperationException(
                $"the edits to {file} overlap");
        }

        var changed = texts.Where(kv => !string.Equals(kv.Value, files[kv.Key], StringComparison.Ordinal))
            .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
        return new KwargMoveResult(changed, moved, kept);
    }

    private static string? Refusal(CallSite site, IReadOnlyList<ConnectionDef> connections, Dictionary<string, string> texts)
    {
        if (site.Kwargs.FirstOrDefault(k => k.Literal is null) is { } computed)
        {
            return $"SQL-local, `{computed.Name}` is not a constant (it uses a variable or a function)";
        }

        if (site.Kwargs.FirstOrDefault(k => SecretLike().IsMatch(k.Name)) is { } secret)
        {
            return $"`{secret.Name}` looks like a credential; credentials are not copied between files";
        }

        if (site.Call.Start.Line != site.Call.End.Line)
        {
            return "the call spans lines";
        }

        if (site.Positional.Count < 2 || site.Kwargs.Any(k => !IsAfter(k.Range.Start, site.Positional[^1].End)))
        {
            return "the options are not all written after the connection and entity arguments";
        }

        if (connections.FirstOrDefault(c => c.Name == site.Connection) is not { } connection)
        {
            return "the connection is not declared in connections.yml";
        }

        if (!texts.ContainsKey(site.File) || !texts.ContainsKey(connection.FilePath))
        {
            return "the call or connections.yml is outside the paths being formatted";
        }

        return null;
    }

    private static bool IsAfter(PzPosition position, PzPosition after) =>
        position.Line > after.Line || (position.Line == after.Line && position.Col >= after.Col);

    private static string? Insert(string yaml, string connectionName, string entityName, string direction,
        IReadOnlyList<KeyValuePair<string, object?>> options, out string? reason)
    {
        reason = null;
        if (YamlText.TryParse(yaml) is not { } doc)
        {
            reason = "connections.yml could not be read as one YAML mapping";
            return null;
        }

        var found = doc.Root.Children.FirstOrDefault(kv => kv.Key is YamlScalarNode { Value: { } v } && v == connectionName);
        if (found.Value is not YamlMappingNode connection)
        {
            reason = $"connection `{connectionName}` is not a block mapping in connections.yml";
            return null;
        }

        if (doc.WholeLineProblem(connection) is { } problem)
        {
            reason = $"the connection `{connectionName}` cannot be edited line by line ({problem})";
            return null;
        }

        var connectionEntries = YamlText.Entries(connection)!;
        var step = 2;
        var entitiesEntry = connectionEntries.FirstOrDefault(e => e.Key.Value == "entities");
        List<string>? lines;
        int after;

        if (entitiesEntry.Key is null)
        {
            lines = EntitiesBlock(YamlText.ColumnOf(connectionEntries[0].Key), step, entityName, direction, options);
            after = doc.EndOfMapping(connection);
        }
        else if (entitiesEntry.Value is YamlMappingNode entities && doc.WholeLineProblem(entities) is null)
        {
            var entityEntries = YamlText.Entries(entities)!;
            var entitiesIndent = YamlText.ColumnOf(entityEntries[0].Key);
            step = Math.Max(1, entitiesIndent - YamlText.ColumnOf(entitiesEntry.Key));
            var entityEntry = entityEntries.FirstOrDefault(e => e.Key.Value == entityName);
            if (entityEntry.Key is null)
            {
                lines = EntityBlock(entitiesIndent, step, entityName, direction, options);
                after = doc.EndOfMapping(entities);
            }
            else if (entityEntry.Value is YamlMappingNode entity && doc.WholeLineProblem(entity) is null)
            {
                if (YamlText.Entries(entity)!.Any(e => e.Key.Value == direction))
                {
                    reason = $"`{direction}:` is already declared for it in connections.yml";
                    return null;
                }

                lines = DirectionBlock(YamlText.ColumnOf(YamlText.Entries(entity)![0].Key), step, direction, options);
                after = doc.EndOfMapping(entity);
            }
            else if (entityEntry.Value is YamlScalarNode { Value: null or "" } &&
                doc.Line(YamlText.LineOf(entityEntry.Key)).TrimEnd().EndsWith(':'))
            {
                lines = DirectionBlock(entitiesIndent + step, step, direction, options);
                after = YamlText.LineOf(entityEntry.Key);
            }
            else
            {
                reason = $"the entity `{entityName}` is not a block mapping in connections.yml";
                return null;
            }
        }
        else
        {
            reason = "`entities:` is not a block mapping in connections.yml";
            return null;
        }

        if (lines is null)
        {
            reason = "an option has no YAML form (a list of maps, or text that needs escapes)";
            return null;
        }

        return doc.InsertAfterLine(after, lines);
    }

    private static List<string>? EntitiesBlock(int indent, int step, string entity, string direction,
        IReadOnlyList<KeyValuePair<string, object?>> options) =>
        EntityBlock(indent + step, step, entity, direction, options) is { } inner ? [Pad(indent) + "entities:", .. inner] : null;

    private static List<string>? EntityBlock(int indent, int step, string entity, string direction,
        IReadOnlyList<KeyValuePair<string, object?>> options) =>
        Key(entity) is { } key && DirectionBlock(indent + step, step, direction, options) is { } inner
            ? [Pad(indent) + key + ":", .. inner]
            : null;

    private static List<string>? DirectionBlock(int indent, int step, string direction,
        IReadOnlyList<KeyValuePair<string, object?>> options)
    {
        var lines = new List<string> { Pad(indent) + direction + ":" };
        return OptionLines(lines, indent + step, step, options) ? lines : null;
    }

    private static bool OptionLines(List<string> lines, int indent, int step, IEnumerable<KeyValuePair<string, object?>> entries)
    {
        foreach (var (name, value) in entries)
        {
            if (Key(name) is not { } key)
            {
                return false;
            }

            var head = Pad(indent) + key;
            switch (value)
            {
                case Dictionary<string, object?> { Count: > 0 } map:
                    lines.Add(head + ":");
                    if (!OptionLines(lines, indent + step, step, map))
                    {
                        return false;
                    }

                    break;
                case Dictionary<string, object?>:
                    lines.Add(head + ": {}");
                    break;
                case List<object?> list:
                    var items = new List<string>();
                    foreach (var item in list)
                    {
                        if (item is Dictionary<string, object?> or List<object?> || Scalar(item) is not { } rendered)
                        {
                            return false;
                        }

                        items.Add(rendered);
                    }

                    lines.Add(head + ": [" + string.Join(", ", items) + "]");
                    break;
                default:
                    if (Scalar(value) is not { } scalar)
                    {
                        return false;
                    }

                    lines.Add(head + ": " + scalar);
                    break;
            }
        }

        return true;
    }

    private static string Pad(int count) => new(' ', count);

    private static string? Key(string name) =>
        PlainKey().IsMatch(name) ? name : PlainScalar().IsMatch(name) && !Reserved.Contains(name) ? name : Quote(name);

    /// <summary>A constant as YAML that reads back as the same value: plain only where no reader could take it for anything
    /// else (a name-like word that is not a reserved one), single-quoted otherwise, null for what has no safe one-line form.</summary>
    internal static string? Scalar(object? value) => value switch
    {
        bool b => b ? "true" : "false",
        long l => l.ToString(CultureInfo.InvariantCulture),
        double d when !double.IsNaN(d) && !double.IsInfinity(d) && d.ToString("R", CultureInfo.InvariantCulture) is var r && !r.Contains('E', StringComparison.Ordinal) => r,
        string s => PlainScalar().IsMatch(s) && !Reserved.Contains(s) ? s : Quote(s),
        _ => null,
    };

    private static string? Quote(string text) =>
        text.Any(c => char.IsControl(c)) ? null : "'" + text.Replace("'", "''", StringComparison.Ordinal) + "'";
}
