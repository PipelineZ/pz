using System.Runtime.CompilerServices;
using Pz.Core.Validation;

namespace Pz.Core.Loading;

/// <summary>Where a mapping entry sits in the file it was loaded from: the key's range and the value's range.</summary>
public readonly record struct YamlEntry(PzSpan Key, PzSpan Value);

/// <summary>The side table of <see cref="YamlMapper"/>: for every mapping it converted, the position of each of
/// its entries, found again from the very <see cref="Dictionary{TKey,TValue}"/> the loader hands out. A mapping
/// reached through a YAML alias has no entry (the aliased node has one home, not two), and a dictionary built
/// by other code has none either, so a lookup that finds nothing means "no range", never a wrong one.
/// One dictionary per mapping, built while converting; nothing reads it unless an error site asks.</summary>
public static class YamlPositions
{
    private static readonly ConditionalWeakTable<Dictionary<string, object?>, Dictionary<string, YamlEntry>> Table = new();

    internal static void Record(Dictionary<string, object?> mapping, string key, YamlEntry entry) =>
        Table.GetOrCreateValue(mapping)[key] = entry;

    public static bool TryGet(Dictionary<string, object?> mapping, string key, out YamlEntry entry)
    {
        entry = default;
        return Table.TryGetValue(mapping, out var entries) && entries.TryGetValue(key, out entry);
    }

    public static PzSpan? KeyRange(Dictionary<string, object?> mapping, string key) =>
        TryGet(mapping, key, out var entry) ? entry.Key : null;

    public static PzSpan? ValueRange(Dictionary<string, object?> mapping, string key) =>
        TryGet(mapping, key, out var entry) ? entry.Value : null;
}
