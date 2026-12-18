using System.Text.Json;
using System.Text.RegularExpressions;
using Pz.Connectors.Abstractions;
using Pz.Engine.Execution;
using Pz.Host;

namespace Pz.Lsp;

/// <summary>What the builtin connectors publish about their options, from the JSON Schemas the validator already
/// reads (<see cref="IConnector.ConnectionConfigSchema"/>, <see cref="IConnector.DatasetConfigSchema"/>), plus
/// the few keys pz itself owns in <c>connections.yml</c>. An external connector that is not restored has no
/// schema here, so it has no option docs; its keys are simply unknown.</summary>
internal static class ConnectorDocs
{
    /// <summary>One option: its schema description, type, allowed values and default, never a value from a project.</summary>
    internal sealed record Option(string Name, string? Description, string? Type, IReadOnlyList<string> Enum, string? Default);

    private static readonly Lazy<ConnectorRegistry> Registry = new(BuiltinConnectors.CreateRegistry);

    private static readonly Dictionary<string, Option> PzOwned = new(StringComparer.Ordinal)
    {
        ["connector"] = new("connector", "The connector that serves this connection (for example `localfiles`, `postgres`, `s3`).", "string", [], null),
        ["entities"] = new("entities", "The things in this place, named the way the place names them. Each entity may declare `read:` and `write:` options.", "object", [], null),
        ["read"] = new("read", "How this entity is read. Declare an option here or at the `source()` call that reads it, never both (PZ0341).", "object", [], null),
        ["write"] = new("write", "How this entity is written. Declare an option here or at the `sink()` call that writes it, never both (PZ0341).", "object", [], null),
    };

    public static IReadOnlyList<string> ConnectorNames =>
        [.. Registry.Value.Sources.Keys.Union(Registry.Value.Sinks.Keys).Order(StringComparer.Ordinal)];

    private static IConnector? ConnectorOf(string name) =>
        Registry.Value.TryGetSource(name, out var source) ? source
        : Registry.Value.TryGetSink(name, out var sink) ? sink : null;

    /// <summary>Options valid at a position in connections.yml, by the key path to its parent mapping
    /// (outermost first: connection, then entities/entity/read|write).</summary>
    public static IReadOnlyList<Option> OptionsAt(string? connector, IReadOnlyList<string> parents)
    {
        var owned = new List<Option>();
        string? schema = null;
        if (parents.Count == 1)
        {
            owned.AddRange([PzOwned["connector"], PzOwned["entities"]]);
            schema = connector is null ? null : ConnectorOf(connector)?.ConnectionConfigSchema;
        }
        else if (parents.Count == 3 && parents[1] == "entities")
        {
            owned.AddRange([PzOwned["read"], PzOwned["write"]]);
        }
        else if (parents.Count == 4 && parents[1] == "entities" && parents[3] is "read" or "write")
        {
            schema = connector is null ? null : ConnectorOf(connector)?.DatasetConfigSchema;
        }

        return [.. owned.Concat(Properties(schema)).DistinctBy(o => o.Name)];
    }

    public static Option? Find(string? connector, IReadOnlyList<string> parents, string key) =>
        OptionsAt(connector, parents).FirstOrDefault(o => o.Name == key);

    /// <summary>The known option nearest to a misspelt key, when one is a close edit away.</summary>
    public static string? Nearest(IEnumerable<string> known, string key)
    {
        var best = known.Select(k => (K: k, D: Distance(k, key))).OrderBy(t => t.D).FirstOrDefault();
        return best.K is not null && best.D <= Math.Max(2, key.Length / 3) ? best.K : null;
    }

    private static IEnumerable<Option> Properties(string? schemaJson)
    {
        if (schemaJson is null)
        {
            yield break;
        }

        using var doc = JsonDocument.Parse(schemaJson);
        if (!doc.RootElement.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object)
        {
            yield break;
        }

        foreach (var p in props.EnumerateObject())
        {
            var v = p.Value;
            yield return new Option(
                p.Name,
                v.TryGetProperty("description", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString() : null,
                v.TryGetProperty("type", out var t) ? (t.ValueKind == JsonValueKind.String ? t.GetString() : t.ToString()) : null,
                v.TryGetProperty("enum", out var e) && e.ValueKind == JsonValueKind.Array
                    ? [.. e.EnumerateArray().Select(x => x.ToString())] : [],
                v.TryGetProperty("default", out var def) ? def.ToString() : null);
        }
    }

    private static int Distance(string a, string b)
    {
        var row = Enumerable.Range(0, b.Length + 1).ToArray();
        for (var i = 1; i <= a.Length; i++)
        {
            var diagonal = row[0];
            row[0] = i;
            for (var j = 1; j <= b.Length; j++)
            {
                var above = row[j];
                row[j] = Math.Min(Math.Min(row[j] + 1, row[j - 1] + 1), diagonal + (a[i - 1] == b[j - 1] ? 0 : 1));
                diagonal = above;
            }
        }

        return row[b.Length];
    }
}

/// <summary>Where a cursor sits in a YAML file, from indentation alone: enough for connections.yml, whose
/// shape is shallow mappings, and independent of whether the file currently parses.</summary>
internal static partial class YamlPath
{
    [GeneratedRegex(@"^(?<indent> *)(?<key>[A-Za-z0-9_.\-]+)\s*:(?<rest>.*)$")]
    private static partial Regex KeyLine();

    public static (int Indent, string Key, string Remainder)? Key(string line)
    {
        var m = KeyLine().Match(line);
        return m.Success ? (m.Groups["indent"].Length, m.Groups["key"].Value, m.Groups["rest"].Value) : null;
    }

    /// <summary>The keys enclosing a line of the given indent, outermost first.</summary>
    public static List<string> Parents(TextBuffer b, int line, int indent)
    {
        var parents = new List<string>();
        for (var l = line - 1; l >= 0 && indent > 0; l--)
        {
            if (Key(b.Line(l)) is { } k && k.Indent < indent)
            {
                parents.Insert(0, k.Key);
                indent = k.Indent;
            }
        }

        return parents;
    }

    /// <summary>The <c>connector:</c> a top-level connection declares, read from the buffer so it holds before a save.</summary>
    public static string? ConnectorOf(TextBuffer b, string connection)
    {
        var inBlock = false;
        for (var l = 0; l < b.LineCount; l++)
        {
            var text = b.Line(l);
            if (Key(text) is not { } k)
            {
                continue;
            }

            if (k.Indent == 0)
            {
                inBlock = k.Key == connection;
            }
            else if (inBlock && k.Key == "connector")
            {
                var value = k.Remainder.Trim().Trim('"', '\'');
                return value.Length == 0 ? null : value;
            }
        }

        return null;
    }
}
