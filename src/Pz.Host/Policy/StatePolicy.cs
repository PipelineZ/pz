using Pz.Contracts;
using Pz.Core.Policy;
using Pz.Core.Validation;

namespace Pz.Host.Policy;

/// <summary>What policy says about one state change (<c>pz state rollback|clear|set</c>, <c>pz cdc drop</c>), which needs no
/// loaded project: the state op is an effect of its own (<c>state_op</c>), hashed like any other, so an approval of
/// "roll raw.orders back" cannot be spent on "clear raw.orders".</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class StatePolicy
{
    /// <summary>The refusal errors (empty when the change may proceed), the effects hash a person would approve, and whether
    /// the project has a policy.yml at all.</summary>
    public sealed record Check(IReadOnlyList<PzError> Errors, string EffectsHash, bool HasPolicy);

    /// <param name="strategy"><c>rollback</c>, <c>clear</c>, <c>set</c> or <c>cdc_drop</c>.</param>
    /// <param name="key">The <c>source.dataset</c> (or cdc source) the change is about.</param>
    public static Check Evaluate(
        string projectDir, string? environment, PolicyActor? actor, string strategy, string key, string? approvedPlan)
    {
        var errors = new List<PzError>();
        var scope = PolicyScopes.Resolve(
            projectDir, environment, actor, ProjectSession.SnapshotEnvironment(), errors, out _);
        var items = EffectCalculator.StateOp(strategy, key);
        var hash = EffectsHasher.Hash(items);
        if (errors.Count > 0)
        {
            return new Check(errors, hash, scope.HasPolicy);
        }

        var decisions = PolicyEvaluator.Evaluate(new PolicyContext(scope, PolicyOperation.StateOp, items, [], []));
        if (decisions.Any(d => d.Verdict == Verdict.Deny))
        {
            return new Check(PolicyEvaluator.ToErrors([.. decisions.Where(d => d.Verdict == Verdict.Deny)], hash), hash, true);
        }

        if (approvedPlan is not null)
        {
            if (!EffectsHasher.Matches(approvedPlan, hash))
            {
                return new Check([PlanGate.Mismatch(projectDir, approvedPlan, hash, items)], hash, scope.HasPolicy);
            }

            return scope.Actor == PolicyActor.Agent && !ApprovalStore.IsApproved(projectDir, hash, TimeProvider.System)
                ? new Check([PlanGate.NotRecorded(hash)], hash, scope.HasPolicy)
                : new Check([], hash, scope.HasPolicy);
        }

        return new Check(PolicyEvaluator.ToErrors(decisions, hash), hash, scope.HasPolicy);
    }
}
