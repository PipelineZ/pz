using Pz.Core.Policy;

namespace Pz.Host.Policy;

/// <summary>What policy.yml says about the rows an actor is shown: the sample cap and the hidden columns.</summary>
internal static class PolicyData
{
    /// <summary>The row limit after <c>budgets.preview_rows</c>.</summary>
    internal static int Limit(PolicyScope? policy, int limit) =>
        policy?.Rules?.Budgets.PreviewRows is { } cap ? (int)Math.Min(limit, Math.Max(1, cap)) : limit;

    /// <summary>The <c>hide_columns</c> globs, or null when none.</summary>
    internal static IReadOnlyList<string>? Hidden(PolicyScope? policy) =>
        policy?.Rules is { HideColumns.Count: > 0 } rules ? rules.HideColumns : null;

    /// <summary>The <c>hide_columns</c> globs of every environment for both actors together, for what a run records once
    /// and anyone may read later (a failing check's sample).</summary>
    internal static IReadOnlyList<string> HiddenForAnyActor(PolicyScope? policy)
    {
        var globs = new List<string>();
        if (policy?.Rules is { } own)
        {
            globs.AddRange(own.HideColumns);
        }

        // Every environment's rules, not only the one this run resolved: a name policy.yml does not list falls back to
        // `default`, and a sample recorded now may be read later under another environment.
        foreach (var environment in policy?.File?.Environments.Values ?? [])
        {
            globs.AddRange(environment.Human?.HideColumns ?? []);
            globs.AddRange(environment.Agent?.HideColumns ?? []);
        }

        return [.. globs.Distinct(StringComparer.Ordinal)];
    }
}
