using YamlDotNet.RepresentationModel;

namespace Pz.Core.Fmt;

/// <summary>What one formatter pass over a file produced: the new text (the original object when nothing changed) and
/// the reasons something was left alone.</summary>
public sealed record FmtTextResult(string Text, IReadOnlyList<string> Kept);

/// <summary>Puts the keys of a connections.yml or a sidecar into <see cref="HouseKeyOrder"/>. Works on the text: a
/// mapping's entries are moved as whole lines (an entry owns its key, its value, the comments written right above it
/// and the comments written right under its last line), so every comment, quote style and blank line survives. A
/// mapping that cannot be moved that way (flow style, anchors, a merge key) is left alone and said so, and a file
/// whose parsed content would differ in anything but key order after the move is not touched at all.</summary>
public static class KeyOrderFormatter
{
    public static FmtTextResult Format(string text, FmtFileKind kind, string file)
    {
        var kept = new List<string>();
        var current = text;
        var skipped = new HashSet<string>(StringComparer.Ordinal);
        var guard = 0;
        while (guard++ < 10_000)
        {
            if (YamlText.TryParse(current) is not { } doc)
            {
                return new FmtTextResult(text, kept);
            }

            var next = Next(doc, kind, skipped);
            if (next is null)
            {
                break;
            }

            var (path, map, order, attach) = next.Value;
            if (doc.Reordered(map, order, attach) is { } moved)
            {
                current = moved;
            }
            else
            {
                skipped.Add(path);
                kept.Add($"{file}: kept: the keys of `{path}` stay in the order written ({doc.WholeLineProblem(map)})");
            }
        }

        if (string.Equals(current, text, StringComparison.Ordinal))
        {
            return new FmtTextResult(text, kept);
        }

        var before = YamlText.TryParse(text);
        var after = YamlText.TryParse(current);
        if (before is null || after is null || YamlText.Canonical(before.Root) != YamlText.Canonical(after.Root))
        {
            kept.Add($"{file}: kept: reordering the keys would have changed more than their order, so the file is unchanged");
            return new FmtTextResult(text, kept);
        }

        return new FmtTextResult(current, kept);
    }

    private static (string Path, YamlMappingNode Map, IReadOnlyList<string> Order, bool Attach)? Next(
        YamlText doc, FmtFileKind kind, HashSet<string> skipped)
    {
        foreach (var scope in Scopes(doc, kind))
        {
            if (skipped.Contains(scope.Path) || YamlText.Entries(scope.Map) is not { Count: > 1 } entries)
            {
                continue;
            }

            var keys = entries.Select(e => e.Key.Value ?? "").ToList();
            var order = scope.Order(keys);
            if (!order.SequenceEqual(keys, StringComparer.Ordinal))
            {
                return (scope.Path, scope.Map, order, scope.Attach);
            }
        }

        return null;
    }

    private sealed record Scope(
        string Path, YamlMappingNode Map, Func<IReadOnlyList<string>, IReadOnlyList<string>> Order, bool Attach);

    /// <summary>Every mapping the tables order, outer before inner, in file order.</summary>
    private static IEnumerable<Scope> Scopes(YamlText doc, FmtFileKind kind)
    {
        if (kind == FmtFileKind.Sidecar)
        {
            yield return new Scope("(top level)", doc.Root, HouseKeyOrder.OrderSidecar, false);
            yield break;
        }

        if (YamlText.Entries(doc.Root) is not { } connections)
        {
            yield break;
        }

        foreach (var (name, value) in connections)
        {
            if (value is not YamlMappingNode connection)
            {
                continue;
            }

            var connectionName = name.Value ?? "";
            yield return new Scope(connectionName, connection, HouseKeyOrder.OrderConnection, true);
            if (YamlText.Entries(connection) is not { } settings)
            {
                continue;
            }

            foreach (var (key, setting) in settings)
            {
                if (key.Value != "entities" || setting is not YamlMappingNode entities ||
                    YamlText.Entries(entities) is not { } entityEntries)
                {
                    continue;
                }

                foreach (var (entityKey, entity) in entityEntries)
                {
                    if (entity is YamlMappingNode entityMap)
                    {
                        yield return new Scope($"{connectionName}.entities.{entityKey.Value}", entityMap,
                            HouseKeyOrder.OrderEntity, true);
                    }
                }
            }
        }
    }
}
