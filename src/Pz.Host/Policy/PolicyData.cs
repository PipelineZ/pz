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
}
