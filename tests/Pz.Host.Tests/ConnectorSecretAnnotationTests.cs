using System.Text.Json;
using System.Text.RegularExpressions;
using Pz.Connectors.Abstractions;

namespace Pz.Host.Tests;

/// <summary>Walks every builtin connector's connection, dataset and output option schema: a property whose name
/// looks like a credential must carry <c>"writeOnly": true</c> (what the analysis manifest and the credential guard
/// key off) or sit on the reviewed allow-list below. A new builtin cannot silently skip the annotation.</summary>
public sealed partial class ConnectorSecretAnnotationTests
{
    [GeneratedRegex("password|secret|token|key|credential|passphrase|connection_string|dsn", RegexOptions.IgnoreCase)]
    private static partial Regex SecretLike();

    /// <summary>Reviewed property names that match the pattern but hold no secret: a column or object name, a
    /// path or URL naming where a key lives, a fingerprint, or a switch.</summary>
    private static readonly HashSet<string> NotSecret = new(StringComparer.Ordinal)
    {
        "token_url", "token_pointer", "key_path", "key_file", "private_key_path", "host_key_fingerprint",
        "idempotency_key_header",
    };

    internal static IEnumerable<(string Connector, string Scope, string Schema)> Schemas()
    {
        var registry = BuiltinConnectors.CreateRegistry();
        foreach (var (name, source) in registry.Sources.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            yield return (name, "connection", source.ConnectionConfigSchema);
            yield return (name, "dataset", source.DatasetConfigSchema);
            if (registry.Sinks.TryGetValue(name, out var sink) && sink is IOutputConfigSchema output)
            {
                yield return (name, "output", output.OutputConfigSchema);
            }
        }
    }

    internal static void Walk(JsonElement node, string path, List<(string Path, string Name, bool WriteOnly)> found)
    {
        if (node.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        if (node.TryGetProperty("properties", out var props) && props.ValueKind == JsonValueKind.Object)
        {
            foreach (var p in props.EnumerateObject())
            {
                var writeOnly = p.Value.ValueKind == JsonValueKind.Object
                    && p.Value.TryGetProperty("writeOnly", out var w) && w.ValueKind == JsonValueKind.True;
                found.Add((path + "/" + p.Name, p.Name, writeOnly));
                Walk(p.Value, path + "/" + p.Name, found);
            }
        }

        foreach (var keyword in new[] { "items", "additionalProperties", "if", "then", "else", "not" })
        {
            if (node.TryGetProperty(keyword, out var sub))
            {
                Walk(sub, path, found);
            }
        }

        foreach (var keyword in new[] { "allOf", "anyOf", "oneOf" })
        {
            if (node.TryGetProperty(keyword, out var arr) && arr.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in arr.EnumerateArray())
                {
                    Walk(item, path, found);
                }
            }
        }

        if (node.TryGetProperty("$defs", out var defs) && defs.ValueKind == JsonValueKind.Object)
        {
            foreach (var d in defs.EnumerateObject())
            {
                Walk(d.Value, path + "/$defs/" + d.Name, found);
            }
        }
    }

    [Fact]
    public void Every_secret_looking_builtin_option_is_write_only_or_reviewed()
    {
        var offenders = new List<string>();
        var scanned = 0;
        foreach (var (connector, scope, schema) in Schemas())
        {
            using var doc = JsonDocument.Parse(schema);
            var found = new List<(string Path, string Name, bool WriteOnly)>();
            Walk(doc.RootElement, "", found);
            scanned += found.Count;
            offenders.AddRange(found
                .Where(f => SecretLike().IsMatch(f.Name) && !f.WriteOnly && !NotSecret.Contains(f.Name))
                .Select(f => $"{connector}.{scope}{f.Path}"));
        }

        Assert.True(scanned > 50, "the walk found almost no properties; the schema traversal is broken");
        Assert.True(offenders.Count == 0,
            "secret-looking properties without writeOnly (annotate them, or review them onto the allow-list): "
            + string.Join(", ", offenders));
    }

    [Fact]
    public void The_allow_list_holds_no_stale_names()
    {
        var present = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, _, schema) in Schemas())
        {
            using var doc = JsonDocument.Parse(schema);
            var found = new List<(string Path, string Name, bool WriteOnly)>();
            Walk(doc.RootElement, "", found);
            foreach (var f in found)
            {
                present.Add(f.Name);
            }
        }

        var stale = NotSecret.Where(n => !present.Contains(n)).ToList();
        Assert.True(stale.Count == 0, "allow-listed names no builtin schema declares: " + string.Join(", ", stale));
    }
}
