using System.Collections;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Pz.Connectors.Abstractions;
using Pz.Engine.Execution;

namespace Pz.Host;

internal static partial class ManifestBuilder
{
    /// <summary>The JSON schema of a builtin connector's read options (<paramref name="write"/> false) or write
    /// options, when it declares properties; null otherwise, which makes <see cref="Options"/> fail closed to the
    /// location allow-list.</summary>
    private static JsonElement? OptionSchema(ConnectorRegistry registry, string connector, bool write)
    {
        string? text;
        if (write)
        {
            text = registry.TryGetSink(connector, out var sink) && sink is IOutputConfigSchema output
                ? output.OutputConfigSchema
                : null;
        }
        else
        {
            text = registry.TryGetSource(connector, out var source) ? source.DatasetConfigSchema : null;
        }

        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }

        try
        {
            using var doc = JsonDocument.Parse(text);
            return HasProperties(doc.RootElement) ? doc.RootElement.Clone() : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool HasProperties(JsonElement? schema) =>
        schema is { ValueKind: JsonValueKind.Object } s
        && s.TryGetProperty("properties", out var props) && props.ValueKind == JsonValueKind.Object
        && props.EnumerateObject().Any();

    /// <summary>An entity's read or write options, secrets removed. The rule is the one connection
    /// <see cref="Settings"/> follow, applied at every depth: a key is kept only if <paramref name="schema"/>
    /// declares it and does not mark it <c>writeOnly</c>, and its nested keys follow the declared nested
    /// <c>properties</c> (or <c>items</c> for a list); a nested map the schema does not describe is dropped.
    /// With no schema, only <see cref="LocationKeys"/> survive, at every depth. Strings have credentials
    /// stripped. Keys are sorted ordinally; null when nothing is left.</summary>
    internal static JsonObject? Options(IReadOnlyDictionary<string, object?> options, JsonElement? schema)
    {
        var result = FilterMap(options, schema, allowList: schema is null);
        return result.Count > 0 ? result : null;
    }

    private static JsonObject FilterMap(
        IEnumerable<KeyValuePair<string, object?>> entries, JsonElement? schema, bool allowList)
    {
        var result = new JsonObject();
        foreach (var (key, value) in entries.OrderBy(e => e.Key, StringComparer.Ordinal))
        {
            JsonElement? child = null;
            if (allowList)
            {
                if (!LocationKeys.Contains(key))
                {
                    continue;
                }
            }
            else
            {
                if (schema is not { ValueKind: JsonValueKind.Object } s
                    || !s.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object
                    || !props.TryGetProperty(key, out var property))
                {
                    continue;
                }

                if (property.ValueKind == JsonValueKind.Object
                    && property.TryGetProperty("writeOnly", out var writeOnly) && writeOnly.ValueKind == JsonValueKind.True)
                {
                    continue;
                }

                child = property;
            }

            if (FilterValue(value, child, allowList) is { } node)
            {
                result[key] = node;
            }
        }

        return result;
    }

    /// <summary>A var's value for the manifest: scalars and lists of them, credentials stripped from text; a mapping
    /// keeps only location keys, like an option with no schema.</summary>
    internal static JsonNode? VarValue(object? value) => FilterValue(value, null, allowList: true);

    private static JsonNode? FilterValue(object? value, JsonElement? schema, bool allowList)
    {
        switch (value)
        {
            case null:
                return null;
            case string s:
                return JsonValue.Create(StripCredentials(s));
            case bool b:
                return JsonValue.Create(b);
            case int or long or short or byte:
                return JsonValue.Create(Convert.ToInt64(value, CultureInfo.InvariantCulture));
            case double or float:
                var d = Convert.ToDouble(value, CultureInfo.InvariantCulture);
                return double.IsFinite(d) ? JsonValue.Create(d) : null;
            case decimal m:
                return JsonValue.Create(m);
            case IEnumerable<KeyValuePair<string, object?>> map:
                return FilterNested(map, schema, allowList);
            case IDictionary dictionary:
                return FilterNested(
                    dictionary.Cast<DictionaryEntry>().Select(e => KeyValuePair.Create((string)e.Key, e.Value)),
                    schema, allowList);
            case IEnumerable list:
                JsonElement? items = !allowList && schema is { ValueKind: JsonValueKind.Object } s2
                    && s2.TryGetProperty("items", out var itemSchema) ? itemSchema : null;
                var array = new JsonArray();
                foreach (var item in list)
                {
                    if (FilterValue(item, items, allowList) is { } kept)
                    {
                        array.Add(kept);
                    }
                }

                return array.Count > 0 ? array : null;
            default:
                return null;
        }
    }

    private static JsonObject? FilterNested(
        IEnumerable<KeyValuePair<string, object?>> map, JsonElement? schema, bool allowList)
    {
        if (!allowList && !HasProperties(schema))
        {
            return null;
        }

        var filtered = FilterMap(map, schema, allowList);
        return filtered.Count > 0 ? filtered : null;
    }
}
