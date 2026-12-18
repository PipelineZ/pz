using Pz.Contracts;
using Pz.Core.Policy;
using Pz.Core.Validation;

namespace Pz.Host.Policy;

/// <summary>The outcome of one rule, in order of severity: <see cref="Deny"/> can never be satisfied by an approval;
/// <see cref="NeedsApproval"/> is satisfied only by a matching approved plan.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum Verdict
{
    Allow,
    NeedsApproval,
    Deny,
}

/// <summary>What is being asked of the project. Authoring (init, validate, docs) is never evaluated.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum PolicyOperation
{
    Run,
    Sandbox,
    Retry,
    Preview,
    StagingQuery,
    StateOp,
}

/// <summary>One rule that did not allow. <see cref="Code"/> is the PZ code a refusal carries; <see cref="Subject"/> is the
/// connection, strategy or node it is about; <see cref="Rule"/> says which rule of which actor in which environment;
/// <see cref="Next"/> is the step to take. Never carries SQL or connection values.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PolicyDecision(Verdict Verdict, string Code, string Subject, string Rule, string Next);

/// <summary>The environment and actor a session evaluates policy for, with the rule set they select. <see cref="File"/> is
/// null when the project has no policy.yml, and then every rule allows. Locally the actor is advisory: whoever holds the
/// shell can change it; server-side enforcement belongs to whatever picks the actor and the environment.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PolicyScope(PolicyFile? File, string Environment, PolicyActor Actor, PolicyRules? Rules)
{
    /// <summary>No policy at all.</summary>
    public static PolicyScope None { get; } = new(null, PolicyFile.DefaultEnvironment, PolicyActor.Human, null);

    public bool HasPolicy => File is not null;

    /// <summary>"prod/agent" -- how a rule names where it applies.</summary>
    public string Label => $"{Environment}/{(Actor == PolicyActor.Agent ? "agent" : "human")}";
}

/// <summary>What one evaluation looks at. <see cref="Effects"/> are the items the operation would have (see
/// <see cref="EffectCalculator"/>), and the connection lists are the connections its nodes read and write.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PolicyContext(
    PolicyScope Scope, PolicyOperation Operation, IReadOnlyList<ChangeEffectItem> Effects,
    IReadOnlyList<string> SourceConnections, IReadOnlyList<string> SinkConnections);

/// <summary>The one policy evaluator: the CLI, the MCP server and any other front end ask it and never re-implement a
/// rule. It returns every decision that is not Allow (aggregate, never fail-one-at-a-time); no decisions means allowed.
/// Policy only narrows what flags and credentials already allow.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class PolicyEvaluator
{
    /// <summary>The strategy a write item or a state op is approved under, or null when it needs no approval name.</summary>
    internal static string? ApprovalKind(ChangeEffectItem item) => item.Kind switch
    {
        "sink_write" when item.Strategy is "replace" or "merge" or "append" => item.Strategy,
        "full_refresh" => "full_refresh",
        "state_op" when item.Strategy == "rollback" => "state_rollback",
        "state_op" when item.Strategy == "clear" => "state_clear",
        "state_op" when item.Strategy == "cdc_drop" => "cdc_drop",
        _ => null,
    };

    public static IReadOnlyList<PolicyDecision> Evaluate(PolicyContext context)
    {
        if (context.Scope.Rules is not { } rules)
        {
            return [];
        }

        var label = context.Scope.Label;
        var decisions = new List<PolicyDecision>();
        var real = context.Operation is PolicyOperation.Run or PolicyOperation.Retry;

        var denied = rules.Run switch
        {
            PolicyRunScope.None => context.Operation is not (PolicyOperation.Preview or PolicyOperation.StagingQuery),
            PolicyRunScope.Sandbox => real || context.Operation == PolicyOperation.StateOp,
            _ => false,
        };
        if (denied)
        {
            var scope = rules.Run == PolicyRunScope.None ? "none" : "sandbox";
            decisions.Add(new PolicyDecision(Verdict.Deny, PzErrorCode.PolicyRunScopeDenied, OperationName(context.Operation),
                $"{label} run: {scope}",
                rules.Run == PolicyRunScope.Sandbox
                    ? "run with --sandbox (MCP: sandbox=true), or ask whoever owns policy.yml"
                    : "ask whoever owns policy.yml to change the run rule for this environment"));
        }

        if (context.Operation is not (PolicyOperation.StagingQuery or PolicyOperation.StateOp) && rules.ReadConnections is { } read)
        {
            foreach (var connection in context.SourceConnections.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)
                         .Where(c => !PolicyGlob.IsMatchAny(read, c)))
            {
                decisions.Add(new PolicyDecision(Verdict.Deny, PzErrorCode.PolicyConnectionDenied, connection,
                    $"{label} connections.read: [{string.Join(", ", read)}]",
                    "read through a permitted connection, or add this one to connections.read"));
            }
        }

        if (real && rules.WriteConnections is { } write)
        {
            foreach (var connection in context.SinkConnections.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)
                         .Where(c => !PolicyGlob.IsMatchAny(write, c)))
            {
                decisions.Add(new PolicyDecision(Verdict.Deny, PzErrorCode.PolicyConnectionDenied, connection,
                    $"{label} connections.write: [{string.Join(", ", write)}]",
                    "write through a permitted connection, or add this one to connections.write"));
            }
        }

        if ((real || context.Operation == PolicyOperation.StateOp) && rules.Approval.Count > 0)
        {
            foreach (var kind in context.Effects.Select(ApprovalKind).Where(k => k is not null && rules.Approval.Contains(k))
                         .Distinct().Order(StringComparer.Ordinal))
            {
                decisions.Add(new PolicyDecision(Verdict.NeedsApproval, PzErrorCode.PolicyApprovalRequired, kind!,
                    $"{label} approval: {kind}",
                    "review `pz plan --json`, then run again with --approved-plan <effectsHash>"));
            }
        }

        return decisions;
    }

    /// <summary>Turns decisions into the errors a refusal carries. <paramref name="effectsHash"/> is what a
    /// <see cref="Verdict.NeedsApproval"/> names as the thing to approve.</summary>
    public static IReadOnlyList<PzError> ToErrors(IReadOnlyList<PolicyDecision> decisions, string? effectsHash)
    {
        var errors = new List<PzError>();
        foreach (var decision in decisions.Where(d => d.Verdict == Verdict.Deny))
        {
            errors.Add(new PzError(decision.Code, decision.Code == PzErrorCode.PolicyRunScopeDenied
                ? $"policy forbids this {decision.Subject} ({decision.Rule})."
                : $"policy does not permit connection '{decision.Subject}' ({decision.Rule}).", PolicyFile.FileName, null,
                decision.Next));
        }

        var approvals = decisions.Where(d => d.Verdict == Verdict.NeedsApproval).ToList();
        if (approvals.Count > 0)
        {
            errors.Add(new PzError(PzErrorCode.PolicyApprovalRequired,
                $"policy requires an approved plan for: {string.Join(", ", approvals.Select(a => a.Subject))} " +
                $"({approvals[0].Rule.Split(' ')[0]}). Effects hash to approve: {effectsHash}",
                PolicyFile.FileName, null, approvals[0].Next));
        }

        return errors;
    }

    private static string OperationName(PolicyOperation operation) => operation switch
    {
        PolicyOperation.Run => "run",
        PolicyOperation.Retry => "retry",
        PolicyOperation.Sandbox => "sandbox run",
        PolicyOperation.StateOp => "state change",
        PolicyOperation.Preview => "preview",
        _ => "staging query",
    };
}
