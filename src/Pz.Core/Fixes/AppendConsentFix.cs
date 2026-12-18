using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;

namespace Pz.Core.Fixes;

/// <summary>The fixes for an incremental dataset feeding a <c>strategy: append</c> output with no recorded
/// consent (PZ0214). The output's options live in its <c>write:</c> block or at its <c>sink()</c> call, and the
/// fix edits whichever holds them. "Switch to merge" is offered only when the output already declares its
/// keys: pz never invents a merge key.</summary>
public static class AppendConsentFix
{
    public const string AcceptTitle = "Accept at-least-once delivery (duplicates: accept)";

    public const string MergeTitle = "Switch to strategy: merge (the declared keys are used)";

    public static IReadOnlyList<PzFix> Compute(EntityBlocks blocks, string connectionsFile, string entity, CallSite? site)
    {
        if (blocks.Find(entity, "write") is { } block)
        {
            return Yaml(blocks.Text, connectionsFile, block);
        }

        return site is { Function: "sink" } ? Call(site) : [];
    }

    /// <summary>The range PZ0214 points at when its output is declared in YAML: the strategy value, else the block key.</summary>
    public static PzSpan? YamlRange(EntityBlocks blocks, string entity) =>
        blocks.Find(entity, "write") is { } block
            ? block.Entries.TryGetValue("strategy", out var strategy) ? strategy.Value : block.Key
            : null;

    /// <summary>The keys the output declares, for the diagnostic's <c>keys</c> parameter.</summary>
    public static string? DeclaredKeys(EntityBlocks blocks, string entity) =>
        blocks.Find(entity, "write") is { } block
            ? block.Options is not null && block.Options.TryGetValue("keys", out var keys) && keys is List<object?> list
                ? string.Join(",", list.OfType<string>())
                : null
            : null;

    private static IReadOnlyList<PzFix> Yaml(string text, string file, EntityBlock block)
    {
        var table = new PzText(text);
        var fixes = new List<PzFix>();
        if (block.Entries.ContainsKey("duplicates") || block.Entries.Count == 0)
        {
            return fixes;
        }

        var eol = LineText.Eol(text);
        PzEdit? accept = null;
        if (block.Entries.TryGetValue("strategy", out var strategy))
        {
            var keyOffset = table.OffsetOf(strategy.Key.Start);
            var valueEnd = table.OffsetOf(strategy.Value.End);
            if (keyOffset < 0 || valueEnd < 0)
            {
                return fixes;
            }

            if (LineText.OpensLine(text, keyOffset))
            {
                var indent = text[LineText.LineStart(text, keyOffset)..keyOffset];
                var at = table.PositionOf(LineText.LineEnd(text, valueEnd));
                accept = new PzEdit(file, new PzSpan(at, at), $"{eol}{indent}duplicates: accept");
            }
            else
            {
                var at = table.PositionOf(valueEnd);
                accept = new PzEdit(file, new PzSpan(at, at), ", duplicates: accept");
            }
        }
        else
        {
            var first = block.Entries.Values.MinBy(e => (e.Key.Start.Line, e.Key.Start.Col));
            var keyOffset = table.OffsetOf(first.Key.Start);
            if (keyOffset < 0)
            {
                return fixes;
            }

            if (LineText.OpensLine(text, keyOffset))
            {
                var lineStart = table.PositionOf(LineText.LineStart(text, keyOffset));
                var indent = text[LineText.LineStart(text, keyOffset)..keyOffset];
                accept = new PzEdit(file, new PzSpan(lineStart, lineStart), $"{indent}duplicates: accept{eol}");
            }
            else
            {
                accept = new PzEdit(file, new PzSpan(first.Key.Start, first.Key.Start), "duplicates: accept, ");
            }
        }

        fixes.Add(new PzFix(AcceptTitle, [accept]));

        if (block.Entries.ContainsKey("keys") && block.Entries.TryGetValue("strategy", out var s))
        {
            fixes.Add(new PzFix(MergeTitle, [new PzEdit(file, s.Value, "merge")]));
        }

        return fixes;
    }

    private static IReadOnlyList<PzFix> Call(CallSite site)
    {
        if (site.Kwargs.Any(k => k.Name == "duplicates") || site.Positional.Count < 2)
        {
            return [];
        }

        var end = site.Kwargs.Count > 0 ? site.Kwargs[^1].Range.End : site.Positional[^1].End;
        var fixes = new List<PzFix>
        {
            new(AcceptTitle, [new PzEdit(site.File, new PzSpan(end, end), ", duplicates: 'accept'")]),
        };

        if (site.Kwargs.Any(k => k.Name == "keys"))
        {
            var strategy = site.Kwargs.FirstOrDefault(k => k.Name == "strategy");
            fixes.Add(new PzFix(MergeTitle,
                [strategy is null
                    ? new PzEdit(site.File, new PzSpan(end, end), ", strategy: 'merge'")
                    : new PzEdit(site.File, strategy.ValueRange, "'merge'")]));
        }

        return fixes;
    }
}
