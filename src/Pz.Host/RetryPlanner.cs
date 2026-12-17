using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Execution;

namespace Pz.Host;

/// <summary>The plan-building core of `pz retry`: the prior-run read, the status guards, the selection build and
/// <see cref="RetryReusePlanner.Plan"/>. Nothing here writes to a console: a refusal is an error, and what a front
/// end prints besides it rides <see cref="RetryPlanResult"/>.</summary>
internal static class RetryPlanner
{
    /// <summary>Exactly one of three outcomes: (1) a <see cref="PzError"/> in the first slot -- the prior run cannot
    /// be retried at all (no prior run, still "running", ended "fatal"); (2) a result whose
    /// <see cref="RetryPlanResult.NothingToRetry"/> is set -- a retryable prior run exists but there is genuinely
    /// nothing to re-run (it already succeeded, or every failed/skipped node has since changed and re-hashed);
    /// (3) a result whose <see cref="RetryPlanResult.Plan"/> is set. The changed-node notices are populated whenever
    /// the prior run's node loop is reached, regardless of whether it ends in (2) or (3): one line per stale node
    /// id, produced before the resulting selection is checked for emptiness. They also carry, on every outcome past
    /// "no prior run", a note when the store cannot tell whether the prior run was a `pz test`.</summary>
    internal static (RetryPlanResult? Result, PzError? Refusal) Build(
        PzHost host, PzProject project, CompiledDag fullDag, string projectDir, bool fullRefresh)
    {
        // The prior run comes from whichever artifact store `state:` resolved to, exactly as
        // `pz run`/`pz clean`/`pz state` compose it. Hardcoding the local store here would fail
        // with PZ0502 under the default remote configuration (state.artifacts defaults to true when the
        // backend is not local, so run_results.json is never written locally). EnsureSchema first so a
        // store that has never been written to reports "no prior run" rather than a missing-table failure.
        //
        // A `pz test` changed no state, so it is never the run to retry: the newest run that is not a test is.
        var backends = host.OpenState(project, projectDir);
        backends.EnsureSchema();
        var prior = backends.Artifacts.ReadAllNewestFirst().FirstOrDefault(run => !run.IsTest);
        if (prior is null)
        {
            return (null, new PzError(PzErrorCode.NoPriorRun,
                "no prior run found under .pz/runs — run 'pz run' first", null, null, "run 'pz run' first"));
        }

        var notices = new List<string>();
        if (prior.CommandUnknown)
        {
            // A SQL Server row from before the store recorded the command: it is retried as before, but say so.
            notices.Add($"note: cannot tell whether run {prior.RunId} was a `pz run` or a `pz test` (it was " +
                "recorded before the state store kept the command); retrying it as the newest run");
        }

        // A crashed run or an orchestrator-level fatal is NOT retryable by
        // selecting on recorded node status alone -- a crash can leave every recorded node showing
        // "success" (intermediate snapshots are committed atomically per node, per
        // RunResultsWriter.WriteSnapshot) with the run's own last-written status still "running", and
        // a "fatal" run may likewise carry only-success recorded nodes if the fatal failure happened
        // between node completions. Both must refuse with a clean, actionable error rather than
        // silently reporting "nothing to retry" — that would mislead the caller into thinking the
        // prior run actually finished.
        if (prior.Status == "running")
        {
            return (null, new PzError(PzErrorCode.PriorRunIncomplete,
                $"prior run was interrupted ({prior.Nodes.Count} node(s) recorded before it stopped); " +
                "re-run 'pz run'", null, null, "re-run 'pz run'"));
        }

        if (prior.Status == "fatal")
        {
            return (null, new PzError(PzErrorCode.PriorRunFatal,
                "prior run ended fatally; re-run 'pz run'", null, null, "re-run 'pz run'"));
        }

        if (prior.Status == "success")
        {
            return (new RetryPlanResult(null, $"nothing to retry (run {prior.RunId} succeeded)", notices), null);
        }

        var currentIds = fullDag.Nodes.Select(n => n.Id.Value).ToHashSet(StringComparer.Ordinal);
        var selection = new HashSet<NodeId>();
        foreach (var node in prior.Nodes)
        {
            if (node.Status is not ("failed" or "skipped"))
            {
                continue;
            }

            if (currentIds.Contains(node.Id))
            {
                selection.Add(new NodeId(node.Id));
            }
            else
            {
                // id = content hash, so an edited-and-therefore-rehashed node simply
                // won't match. It is only picked back up if it's an ancestor/descendant of some
                // OTHER selected (still-matching) node, via the normal selection-expansion.
                notices.Add($"note: {node.Name} changed since the failed run; run 'pz run' for a full pass if needed");
            }
        }

        if (selection.Count == 0)
        {
            return (new RetryPlanResult(null, "nothing to retry (project changed)", notices), null);
        }

        // Plan reuse + carry-forward from the prior run's artifact. Both degrade to empty when staging
        // is gone or --full-refresh was passed.
        var (reuse, carriedForward) = RetryReusePlanner.Plan(fullDag, prior, selection, projectDir, fullRefresh);
        return (new RetryPlanResult(new RetryPlan(prior, selection, reuse, carriedForward), null, notices), null);
    }
}
