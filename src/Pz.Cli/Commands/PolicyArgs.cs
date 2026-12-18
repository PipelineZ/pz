using System.CommandLine;
using Pz.Core.Policy;
using Pz.Host.Policy;

namespace Pz.Cli.Commands;

/// <summary>The policy options every verb understands: <c>--env</c> and <c>--actor</c> (recursive, on the root) and
/// <c>--approved-plan</c> (on the verbs that execute). They reach the verb's own code through an
/// <see cref="AsyncLocal{T}"/> set around the action, so a verb's <c>Execute</c> signature and its direct callers
/// (tests) are untouched; outside an action every value is null, which is "no option given".</summary>
internal static class PolicyArgs
{
    public static Option<string?> Env { get; } = new("--env")
    {
        Description = "The policy environment (rules of policy.yml); falls back to PZ_ENV, then 'default'",
        Recursive = true,
    };

    public static Option<string?> Actor { get; } = new("--actor")
    {
        Description = "Who is acting for policy.yml: human (default) or agent; falls back to PZ_ACTOR. " +
            "Locally this is advisory: whoever holds the shell can change it",
        Recursive = true,
    };

    public static Option<string?> ApprovedPlan { get; } = new("--approved-plan")
    {
        Description = "The effectsHash (from `pz plan --json`) a person approved: the run is refused (PZ0625) unless " +
            "its effects hash to exactly this, and policy.yml `approval` strategies (PZ0623) are satisfied only by it",
    };

    private sealed record Values(string? Env, string? Actor, string? ApprovedPlan);

    private static readonly AsyncLocal<Values?> Current = new();

    public static string? EnvValue => Current.Value?.Env;

    public static PolicyActor? ActorValue => PolicyScopes.ParseActor(Current.Value?.Actor);

    public static string? ApprovedPlanValue => Current.Value?.ApprovedPlan;

    /// <summary>Registers the options that belong to the root.</summary>
    public static void AddGlobal(RootCommand root)
    {
        root.Options.Add(Env);
        root.Options.Add(Actor);
    }

    /// <summary>Runs <paramref name="action"/> with this parse's policy options in scope.</summary>
    public static async Task<int> With(ParseResult parse, Func<Task<int>> action)
    {
        Current.Value = Read(parse);
        try
        {
            return await action().ConfigureAwait(false);
        }
        finally
        {
            Current.Value = null;
        }
    }

    /// <summary>The synchronous form.</summary>
    public static int With(ParseResult parse, Func<int> action)
    {
        Current.Value = Read(parse);
        try
        {
            return action();
        }
        finally
        {
            Current.Value = null;
        }
    }

    private static Values Read(ParseResult parse) => new(
        parse.GetValue(Env), parse.GetValue(Actor),
        parse.CommandResult.Command.Options.Contains(ApprovedPlan) ? parse.GetValue(ApprovedPlan) : null);
}
