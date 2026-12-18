using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;

namespace Pz.Host.Policy;

/// <summary>The gate a run passes before any source is read: policy.yml's verdicts for the session's actor, then the
/// approved plan. It recomputes the effects of the effective selection from the compiled DAG (nothing executes) and
/// refuses a run whose effects are not what a person approved. With no policy and no approved plan it costs nothing and
/// says nothing.</summary>
internal static class PlanGate
{
    private const int MaxLines = 20;

    /// <summary>The refusal errors, empty when the run may proceed.</summary>
    internal static IReadOnlyList<PzError> Check(
        ProjectSession session, CompiledDag fullDag, IReadOnlySet<NodeId>? selection, RunRequest request)
    {
        var scope = session.Policy;
        if (!scope.HasPolicy && request.ApprovedPlan is null)
        {
            return [];
        }

        var effective = RunOrchestrator.EffectiveNodeIds(fullDag, selection);
        IReadOnlyList<DagNode> nodes = [.. fullDag.Nodes.Where(n => effective is null || effective.Contains(n.Id))];
        var items = EffectCalculator.Items(nodes, request.FullRefresh);
        var hash = EffectsHasher.Hash(items);
        var operation = request.Mode != RunMode.Run ? PolicyOperation.Sandbox
            : request.Retry is not null ? PolicyOperation.Retry : PolicyOperation.Run;
        var decisions = EffectCalculator.Decide(scope, operation, nodes, items);

        if (decisions.Any(d => d.Verdict == Verdict.Deny))
        {
            return PolicyEvaluator.ToErrors([.. decisions.Where(d => d.Verdict == Verdict.Deny)], hash);
        }

        if (request.ApprovedPlan is { } approved && request.Mode != RunMode.Test)
        {
            if (!EffectsHasher.Matches(approved, hash))
            {
                return [Mismatch(session.ProjectDir, approved, hash, items)];
            }

            return request.Mode == RunMode.Run && scope.Actor == PolicyActor.Agent &&
                !ApprovalStore.IsApproved(session.ProjectDir, hash, session.Time)
                ? [NotRecorded(hash)]
                : [];
        }

        return PolicyEvaluator.ToErrors(decisions, hash);
    }

    /// <summary>The write budget of the session's rules, or null when they set none.</summary>
    internal static WriteBudget? BudgetOf(PolicyScope scope) =>
        scope.Rules?.Budgets is { MaxRowsWritten: not null } or { MaxBytesWritten: not null }
            ? new WriteBudget(scope.Rules.Budgets.MaxRowsWritten, scope.Rules.Budgets.MaxBytesWritten)
            : null;

    /// <summary>The hash as events and messages spell it: <c>sha256:</c> and lowercase hex.</summary>
    internal static string Normalize(string hash)
    {
        var text = hash.Trim();
        return text.StartsWith(EffectsHasher.Prefix, StringComparison.OrdinalIgnoreCase)
            ? EffectsHasher.Prefix + text[EffectsHasher.Prefix.Length..].ToLowerInvariant()
            : EffectsHasher.Prefix + text.ToLowerInvariant();
    }

    /// <summary>The refusal for an agent's approved plan that no person recorded: the hash is right, but an agent can
    /// compute the hash itself, so only a record written by <c>pz approve</c> counts.</summary>
    internal static PzError NotRecorded(string hash) => new(PzErrorCode.PolicyApprovalNotRecorded,
        $"the approved plan {Normalize(hash)} matches this run's effects, but no unexpired approval for it was recorded; " +
        "an agent cannot approve its own plan; nothing was read or written",
        null, null, $"ask a person to review the plan and run `pz approve {Normalize(hash)}` in a shell, then run again");

    internal static PzError Mismatch(
        string projectDir, string approved, string actual, IReadOnlyList<ChangeEffectItem> items)
    {
        var lines = EffectCalculator.Describe(items, ReadPlanJsonEffects(projectDir, approved));
        var shown = lines.Take(MaxLines).Select(l => "  " + l);
        var more = lines.Count > MaxLines ? $"\n  ... and {lines.Count - MaxLines} more" : string.Empty;
        return new PzError(PzErrorCode.PolicyApprovedPlanMismatch,
            $"the approved plan {Normalize(approved)} does not match the effects this run would have ({actual}); " +
            $"nothing was read or written.\n{string.Join("\n", shown)}{more}",
            null, null, "run `pz plan --json` again, review the effects, and approve the new effectsHash");
    }

    /// <summary>The effects <c>.pz/target/plan.json</c> recorded, when its hash is the approved one (it covers the whole
    /// project, so it can only explain an approval of a whole-project plan); otherwise null.</summary>
    private static IReadOnlyList<ChangeEffectItem>? ReadPlanJsonEffects(string projectDir, string approved)
    {
        try
        {
            var path = Path.Combine(projectDir, ".pz", "target", "plan.json");
            if (!File.Exists(path))
            {
                return null;
            }

            using var doc = JsonDocument.Parse(File.ReadAllBytes(path));
            if (!doc.RootElement.TryGetProperty("effectsHash", out var hash) ||
                hash.GetString() is not { } recorded || !EffectsHasher.Matches(approved, recorded) ||
                !doc.RootElement.TryGetProperty("effects", out var effects))
            {
                return null;
            }

            return [.. effects.EnumerateArray().Select(e => new ChangeEffectItem
            {
                Kind = e.GetProperty("kind").GetString() ?? string.Empty,
                NodeId = e.GetProperty("nodeId").GetString() ?? string.Empty,
                Target = e.GetProperty("target").GetString() ?? string.Empty,
                Strategy = e.TryGetProperty("strategy", out var s) ? s.GetString() : null,
                MergeKeys = e.TryGetProperty("mergeKeys", out var k) ? [.. k.EnumerateArray().Select(x => x.GetString() ?? string.Empty)] : null,
                Duplicates = e.TryGetProperty("duplicates", out var d) ? d.GetString() : null,
            })];
        }
        catch (Exception ex) when (ex is IOException or JsonException or InvalidOperationException or KeyNotFoundException)
        {
            return null;
        }
    }
}
