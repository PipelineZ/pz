using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;

namespace Pz.Core.Fixes;

/// <summary>The fixes for an entity side declared on both surfaces (PZ0341): drop the call's options and keep
/// the YAML block, or drop the block and keep the call's options. Both are pure functions of the two files'
/// text, and each is offered only when its edits are total.</summary>
public static class SurfaceSplitFix
{
    /// <param name="direction"><c>read</c> or <c>write</c>: which block of <paramref name="entity"/> collides.</param>
    public static IReadOnlyList<PzFix> Compute(CallSite site, EntityBlocks blocks, string connectionsFile,
        string entity, string direction)
    {
        if (site.Kwargs.Count == 0 || site.Positional.Count < 2 || blocks.Find(entity, direction) is not { } block)
        {
            return [];
        }

        var fixes = new List<PzFix>();
        var lastPositional = site.Positional[^1].End;
        var lastKwarg = site.Kwargs[^1].Range.End;

        // Keep the block: delete `, k: v, ...` from the end of the entity argument to the end of the last option.
        if (site.Kwargs.All(k => LineText.After(k.Range.Start, lastPositional)))
        {
            fixes.Add(new PzFix($"Keep the `{direction}:` block, drop the call's options",
                [new PzEdit(site.File, new PzSpan(lastPositional, lastKwarg), "")]));
        }

        // Keep the call's options: delete the block, and carry over what the call does not already say.
        var table = new PzText(blocks.Text);
        var removed = LineText.KeyBlock(table, block.OnlyDirection ? block.EntityKey : block.Key);
        if (removed is { } span && Carried(site, block) is { } carried)
        {
            var edits = new List<PzEdit> { new(connectionsFile, span, "") };
            if (carried.Length > 0)
            {
                var end = site.Kwargs.Count > 0 && LineText.After(lastKwarg, lastPositional) ? lastKwarg : lastPositional;
                edits.Add(new PzEdit(site.File, new PzSpan(end, end), carried));
            }

            fixes.Add(new PzFix($"Keep the call's options, drop the `{direction}:` block", edits));
        }

        return fixes;
    }

    /// <summary>The block's options as <c>, k: v</c> text for the call, minus the names the call already
    /// declares; null when one of them has no one-line literal.</summary>
    private static string? Carried(CallSite site, EntityBlock block)
    {
        var declared = site.Kwargs.Select(k => k.Name).ToHashSet(StringComparer.Ordinal);
        var text = "";
        foreach (var (key, value) in block.Options ?? new Dictionary<string, object?>())
        {
            if (declared.Contains(key))
            {
                continue;
            }

            if (LineText.ScribanLiteral(value) is not { } literal)
            {
                return null;
            }

            text += $", {key}: {literal}";
        }

        return text;
    }
}
