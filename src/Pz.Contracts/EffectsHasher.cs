using System.Security.Cryptography;
using System.Text.Json;

namespace Pz.Contracts;

/// <summary>The one definition of "the effects a run would have" as bytes and as a hash. A plan, a sandbox change
/// report and an approval all hash the same <see cref="ChangeEffectItem"/> list through here, so two sides that
/// agree on the items agree on the hash. The canonical bytes are compact JSON, items sorted by (kind, node id,
/// target) in ordinal order, fixed field order, no row counts, timestamps or paths: a hash is stable across
/// machines, operating systems and working directories.</summary>
public static class EffectsHasher
{
    /// <summary>The prefix every effects hash carries.</summary>
    public const string Prefix = "sha256:";

    /// <summary>The canonical bytes of <paramref name="items"/>.</summary>
    public static byte[] Canonical(IEnumerable<ChangeEffectItem> items)
    {
        using var stream = new MemoryStream();
        using (var json = new Utf8JsonWriter(stream))
        {
            json.WriteStartArray();
            foreach (var item in Sorted(items))
            {
                json.WriteStartObject();
                json.WriteString("kind", item.Kind);
                json.WriteString("node_id", item.NodeId);
                json.WriteString("target", item.Target);
                if (item.Strategy is { } strategy)
                {
                    json.WriteString("strategy", strategy);
                }

                if (item.MergeKeys is { } keys)
                {
                    json.WriteStartArray("merge_keys");
                    foreach (var key in keys)
                    {
                        json.WriteStringValue(key);
                    }

                    json.WriteEndArray();
                }

                if (item.Duplicates is { } duplicates)
                {
                    json.WriteString("duplicates", duplicates);
                }

                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        return stream.ToArray();
    }

    /// <summary><c>sha256:</c> and the lowercase hex digest of <see cref="Canonical"/>.</summary>
    public static string Hash(IEnumerable<ChangeEffectItem> items) =>
        Prefix + Convert.ToHexString(SHA256.HashData(Canonical(items))).ToLowerInvariant();

    /// <summary>The items in canonical order.</summary>
    public static IReadOnlyList<ChangeEffectItem> Sorted(IEnumerable<ChangeEffectItem> items) =>
        [.. items
            .OrderBy(i => i.Kind, StringComparer.Ordinal)
            .ThenBy(i => i.NodeId, StringComparer.Ordinal)
            .ThenBy(i => i.Target, StringComparer.Ordinal)];

    /// <summary>Compares two hashes the way a gate must: case-insensitive on the hex, and a bare digest is
    /// accepted for a prefixed one.</summary>
    public static bool Matches(string approved, string actual) =>
        string.Equals(Normalize(approved), Normalize(actual), StringComparison.OrdinalIgnoreCase);

    private static string Normalize(string hash)
    {
        var text = hash.Trim();
        return text.StartsWith(Prefix, StringComparison.OrdinalIgnoreCase) ? text[Prefix.Length..] : text;
    }
}
