using Pz.Core.Policy;
using Pz.Core.Validation;

namespace Pz.Host.Policy;

/// <summary>Resolves which rules apply: the environment (<c>--env</c>, else <c>PZ_ENV</c>, else <c>default</c>), the
/// actor (an explicit one, else <c>PZ_ACTOR=agent</c>, else human) and the matching rule set of the project's
/// policy.yml. No policy.yml resolves to <see cref="PolicyScope.None"/>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class PolicyScopes
{
    /// <summary>The scope, or errors: a malformed policy.yml (PZ0620), or an environment policy.yml does not list under
    /// <c>strict_env: true</c> (PZ0622). An unlisted environment otherwise falls back to <c>default</c> and
    /// <paramref name="notice"/> says so, so a typo on prod is visible.</summary>
    public static PolicyScope Resolve(
        string projectDir, string? environment, PolicyActor? actor, IReadOnlyDictionary<string, string> env,
        List<PzError> errors, out string? notice)
    {
        notice = null;
        PolicyFile? file;
        // policy.yml as saved, always: an unsaved buffer never changes who may do what, whichever caller asks.
        using (Pz.Core.Loading.ProjectFiles.Use(null))
        {
            file = PolicyLoader.Load(projectDir, errors);
        }

        var name = !string.IsNullOrWhiteSpace(environment) ? environment
            : env.TryGetValue("PZ_ENV", out var fromEnv) && !string.IsNullOrWhiteSpace(fromEnv) ? fromEnv
            : PolicyFile.DefaultEnvironment;
        var who = actor ?? (env.TryGetValue("PZ_ACTOR", out var fromActor) &&
            string.Equals(fromActor, "agent", StringComparison.OrdinalIgnoreCase) ? PolicyActor.Agent : PolicyActor.Human);
        if (file is null)
        {
            return who == PolicyActor.Human ? PolicyScope.None : new PolicyScope(null, PolicyFile.DefaultEnvironment, who, null);
        }


        if (!file.Environments.TryGetValue(name, out var selected))
        {
            if (file.StrictEnv)
            {
                errors.Add(new PzError(PzErrorCode.PolicyConnectionDenied,
                    $"environment '{name}' is not listed in policy.yml and strict_env is true.", PolicyFile.FileName, null,
                    $"use one of: {string.Join(", ", file.Environments.Keys.Order(StringComparer.Ordinal))}"));
                return PolicyScope.None;
            }

            if (!string.Equals(name, PolicyFile.DefaultEnvironment, StringComparison.Ordinal))
            {
                notice = $"policy: environment '{name}' is not listed in policy.yml; using '{PolicyFile.DefaultEnvironment}'";
            }

            file.Environments.TryGetValue(PolicyFile.DefaultEnvironment, out selected);
        }

        return new PolicyScope(file, name, who, selected?.For(who));
    }

    /// <summary>The parse of a name given as <c>--actor</c> / <c>actor</c>: <c>human</c> or <c>agent</c>, else null.</summary>
    public static PolicyActor? ParseActor(string? text) => text?.Trim().ToLowerInvariant() switch
    {
        "human" => PolicyActor.Human,
        "agent" => PolicyActor.Agent,
        _ => null,
    };
}
