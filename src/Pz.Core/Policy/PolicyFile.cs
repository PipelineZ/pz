namespace Pz.Core.Policy;

/// <summary>What a run may do: the parsed <c>policy.yml</c>. The file only ever narrows what flags and credentials
/// already allow. <see cref="Environments"/> maps a free-form environment name to its rules; <c>default</c> applies
/// when the environment is unset or unlisted (unless <see cref="StrictEnv"/>).</summary>
public sealed record PolicyFile(
    bool StrictEnv, IReadOnlyDictionary<string, PolicyEnvironment> Environments)
{
    /// <summary>The file's name at the project root.</summary>
    public const string FileName = "policy.yml";

    /// <summary>The environment name used when none is given or the given one is not listed.</summary>
    public const string DefaultEnvironment = "default";

    /// <summary>The strategies an <c>approval</c> list may name.</summary>
    public static readonly IReadOnlyList<string> ApprovalStrategies =
        ["replace", "merge", "append", "full_refresh", "state_rollback", "state_clear", "cdc_drop"];
}

/// <summary>The rule sets of one environment; a null set means no restriction for that kind of actor.</summary>
public sealed record PolicyEnvironment(PolicyRules? Human, PolicyRules? Agent)
{
    public PolicyRules? For(PolicyActor actor) => actor == PolicyActor.Agent ? Agent : Human;
}

/// <summary>Who is acting. Locally this is advisory: whoever holds the shell can change it.</summary>
public enum PolicyActor
{
    Human,
    Agent,
}

/// <summary>What <c>run:</c> allows: nothing, <c>--sandbox</c> only, or everything.</summary>
public enum PolicyRunScope
{
    None,
    Sandbox,
    Real,
}

/// <summary>One actor's rules in one environment. A null member is "no restriction": a file with only
/// <c>run: sandbox</c> is valid. <see cref="ReadConnections"/>/<see cref="WriteConnections"/> are globs (only
/// <c>*</c>, case-sensitive) over connection names.</summary>
public sealed record PolicyRules(
    PolicyRunScope? Run,
    IReadOnlyList<string>? ReadConnections,
    IReadOnlyList<string>? WriteConnections,
    IReadOnlyList<string> Approval,
    IReadOnlyList<string> HideColumns,
    PolicyBudgets Budgets);

/// <summary>Limits enforced while the run executes (rows and bytes written, summed over sinks) and on what an actor
/// is shown (<see cref="PreviewRows"/>).</summary>
public sealed record PolicyBudgets(long? PreviewRows, long? MaxRowsWritten, long? MaxBytesWritten)
{
    public static readonly PolicyBudgets None = new(null, null, null);

    public bool IsEmpty => PreviewRows is null && MaxRowsWritten is null && MaxBytesWritten is null;
}

/// <summary>The one glob definition: <c>*</c> matches any run of characters (including none), everything else
/// matches itself, and matching is ordinal and case-sensitive.</summary>
public static class PolicyGlob
{
    public static bool IsMatch(string pattern, string text)
    {
        int p = 0, t = 0, star = -1, mark = 0;
        while (t < text.Length)
        {
            if (p < pattern.Length && pattern[p] == '*')
            {
                star = p++;
                mark = t;
            }
            else if (p < pattern.Length && pattern[p] == text[t])
            {
                p++;
                t++;
            }
            else if (star >= 0)
            {
                p = star + 1;
                t = ++mark;
            }
            else
            {
                return false;
            }
        }

        while (p < pattern.Length && pattern[p] == '*')
        {
            p++;
        }

        return p == pattern.Length;
    }

    public static bool IsMatchAny(IEnumerable<string> patterns, string text) =>
        patterns.Any(pattern => IsMatch(pattern, text));
}
