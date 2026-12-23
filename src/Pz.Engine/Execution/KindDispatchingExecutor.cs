using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Engine.Checks;
using Pz.Engine.Dispatch;
using Pz.Engine.Resilience;

namespace Pz.Engine.Execution;

/// <summary>Dispatches by NodeKind; wraps executor exceptions into a Failed NodeResult carrying
/// PZ0501 (message = underlying exception message; OperationCanceledException is NOT wrapped — it
/// propagates so the dispatcher can distinguish cancellation from failure).
/// <see cref="RunOrchestrator"/> is the SOLE publisher of <see cref="IRunEvents.NodeCompleted"/> — this
/// executor must not also fire it, or every node's completion would be reported twice.
///
/// Retries live HERE, wrapped around the inner executor call, because this
/// is the one place a thrown <see cref="PzConnectorException"/> still carries <c>IsTransient</c>/
/// <c>RetryAfter</c> — any outer decorator would only ever see the already-wrapped PZ0501
/// <see cref="NodeResult"/> below, with transience erased. Only <see cref="PzConnectorException"/> with
/// <see cref="PzConnectorException.IsTransient"/> true retries (up to the resolved policy's
/// <c>MaxAttempts</c> — a non-null <paramref name="policy"/> ctor argument is an explicit override used
/// for every node; when null (production), <see cref="RetryPolicyResolver.Resolve(DagNode)"/> resolves
/// per node from its owning source/sink instance config, cascading to <see cref="RetryPolicy.Default"/>);
/// every other exception — including a transient one that has exhausted its
/// attempts — falls through to the same PZ0501-wrapping path. Cancellation
/// (<see cref="OperationCanceledException"/>), whether from the node itself or from the backoff delay,
/// still propagates uncaught. <see cref="NodeStarted"/> fires exactly once per node regardless of retry
/// count — a retry is silent at this boundary; <see cref="IRunEvents.RetryScheduled"/> is the visible
/// signal, fired once per scheduled retry, before its delay. The final <see cref="NodeResult.Duration"/>
/// covers every attempt (the stopwatch starts once, before the first try).
///
/// Retry safety: only <see cref="NodeKind.SourceLoad"/> and <see cref="NodeKind.SinkWrite"/> nodes
/// are ever retried in practice, and both are safe to retry. SourceLoad retry safety has two regimes.
/// Without StablePartitionIds: ingest is all-or-nothing — IngestArrowAsync drops the target staging
/// table on any failure, so a retried attempt always starts from a clean table. Partition mode:
/// completed partitions' rows persist in the main staging table across attempts BY DESIGN, with the
/// pz_meta ledger recording exactly which partitions they came from (updated atomically with the data);
/// a retried attempt consults the ledger and re-runs only what is missing, so the table is never partial
/// with respect to what the ledger claims. SinkWrite is safe because
/// <see cref="SinkWriteExecutor"/> opens a fresh write session per attempt, aborts that session on any
/// write-phase failure before the exception propagates (commit is attempted at most once, after every
/// batch has been written), and connectors that write durable files do so via temp-write-then-atomic-move
/// (mirroring <see cref="Pz.Engine.Artifacts.RunResultsWriter"/>'s own pattern) — so a failed attempt
/// never leaves a partially-visible output for the next attempt to build on. <see cref="NodeKind.Pipeline"/>
/// (and <see cref="NodeKind.Check"/>) nodes are never retried in practice: their failures come from plain
/// DuckDB SQL exceptions, which are not <see cref="PzConnectorException"/>, so the `when (ex.IsTransient
/// ...)` guard below never matches them — they fall straight through to the PZ0501-wrapping path.
///
/// A per-instance <see cref="Resilience.CircuitBreaker"/> (resolved once,
/// via <see cref="RunContext.Breakers"/>) gates every attempt, including the first -- <c>null</c> (no
/// <c>engine.breaker:</c> configured, or a Pipeline/Check node with no owning instance) makes the gate a
/// complete no-op. When
/// non-null, the gate sits at the TOP of every loop iteration (not just the first): a probe that fails
/// transiently and is still eligible for a policy retry reopens the breaker via
/// <see cref="Resilience.CircuitBreaker.RecordTransientFailure"/> BEFORE that retry's next iteration begins,
/// so the next iteration's gate re-enters <see cref="Resilience.CircuitBreaker.TryEnter"/> exactly like a
/// fresh node dispatch would. <c>openWaits</c> is scoped to the whole node execution (declared outside the
/// attempt loop), not reset per attempt, so <see cref="MaxOpenWaits"/> bounds TOTAL open-wait time across
/// every attempt to <c>MaxOpenWaits × cool-down</c> -- the no-hang guarantee.</summary>
public sealed class KindDispatchingExecutor(
    RetryPolicy? policy = null, Random? jitter = null, Func<TimeSpan, CancellationToken, Task>? delay = null)
    : INodeExecutor
{
    /// <summary>Bounds total gate-wait time to <c>MaxOpenWaits × cool-down</c> per node execution (across
    /// every attempt) -- past this, the node gives up with PZ0506 rather than waiting indefinitely for a
    /// breaker that may stay open far longer than any one run should block on.</summary>
    private const int MaxOpenWaits = 2;

    private readonly SourceLoadExecutor _sourceLoad = new();
    private readonly PipelineExecutor _pipeline = new();
    private readonly CheckExecutor _check = new();
    private readonly SinkWriteExecutor _sinkWrite = new();
    private readonly RetryPolicy? _policyOverride = policy;
    private readonly Random _jitter = jitter ?? Random.Shared;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay = delay ?? Task.Delay;

    /// <summary>How long a node cancelled for exceeding <c>engine.node_timeout</c> has to unwind before
    /// it is declared unresponsive. Cooperative code stops in milliseconds; this only has to outlast a
    /// connector closing a socket or DuckDB interrupting a statement.</summary>
    private static readonly TimeSpan StopGrace = TimeSpan.FromSeconds(30);

    /// <summary>Test seam: replaces the per-kind executors, so the attempt loop can be driven by a node
    /// that hangs or ignores cancellation on demand.</summary>
    internal Func<NodeKind, INodeExecutor>? ExecutorOverride { get; init; }

    public async Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct)
    {
        // Counted here, not read back from ctx.Attempts: that map and ctx.Facts are keyed by node id and shared by
        // with-clones, so a node refused by an open breaker would otherwise report an earlier execution's numbers.
        var attempts = new StrongBox<int>(0);
        var result = await ExecuteWithRetriesAsync(node, ctx, attempts, ct).ConfigureAwait(false);
        var recorder = attempts.Value > 0 && ctx.Facts.TryGetValue(node.Id, out var r) ? r : null;
        var remote = attempts.Value > 0 && ctx.Remote.TryGetValue(node.Id, out var accumulator) ? accumulator : null;
        var facts = NodeFacts.From(node, recorder, attempts.Value, remote);
        if (remote is not null && remote.Drops != StatsDrop.None)
        {
            ctx.NoteStatsDrops(facts.Connector ?? "connector", remote.Drops);
        }

        result = result with { Facts = facts };
        result = await ProfileAsync(node, ctx, result, ct).ConfigureAwait(false);
        result = await WithholdWatermarkAsync(node, ctx, result, ct).ConfigureAwait(false);
        result = await DataAsOfAsync(node, ctx, result, ct).ConfigureAwait(false);
        // Tells a reader that applies the AI counts-only rule (px) that the project masked anything when this ran.
        return ctx.CheckSamples is { WithholdsAnything: true }
            ? result with
            {
                CheckObserved = result.CheckObserved is { } o ? o with { Masked = true } : null,
                DataAsOf = result.DataAsOf is { } d ? d with { Masked = true } : null,
            }
            : result;
    }

    /// <summary>A succeeded SourceLoad's candidate watermark whose cursor column is marked or hidden (the strictest
    /// reader, as for check samples): every record of the run writes it without its value, and the raw value goes to the
    /// run's own <c>pz_meta.watermark_candidates</c> so a <c>pz retry</c> can still advance from it. If that write
    /// fails, the candidate is dropped rather than recorded: the store does not advance and the next run re-reads the
    /// slice, which is safe, where a recorded value would not be.</summary>
    private static async Task<NodeResult> WithholdWatermarkAsync(
        DagNode node, RunContext ctx, NodeResult result, CancellationToken ct)
    {
        if (result is not { Status: NodeStatus.Success, WatermarkCandidate: { } candidate }
            || ctx.CheckSamples is not { } mask || !mask.WithholdsValueOf(candidate.Cursor, [node.Name, node.Label]))
        {
            return result;
        }

        try
        {
            await WatermarkCandidateLedger.WriteAsync(ctx.Duck, node.Id.Value, candidate, ct).ConfigureAwait(false);
            return result with { WatermarkWithheld = true };
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            ctx.Notice?.Invoke($"source '{node.DisplayName}': the watermark of its marked cursor could not be kept in " +
                "the run's staging, so it does not advance this run");
            return result with { WatermarkCandidate = null };
        }
    }

    /// <summary>A sink write that ran and succeeded, with an event-time column: the newest event time in what it wrote
    /// and the rows it was taken over (<see cref="Pz.Contracts.DataAsOf"/>). A view pipeline is not probed (it would run
    /// the view again). Failure-proof: a probe that throws records nothing, or a reason for a declared column.</summary>
    private static async Task<NodeResult> DataAsOfAsync(DagNode node, RunContext ctx, NodeResult result, CancellationToken ct)
    {
        if (result is not { Status: NodeStatus.Success, Provenance: null }
            || node.Definition is not SinkOutputDef { EventTime: { } eventTime } sink)
        {
            return result;
        }

        var declared = eventTime.IsDeclared;
        Pz.Contracts.DataAsOf Fact(long rows, long nulls, string? max, bool withheld, string? reason) => new()
        {
            Column = eventTime.Column, Source = eventTime.Source, Max = max, Rows = rows, Nulls = nulls,
            Strategy = sink.Output.Mode, Withheld = withheld ? Pz.Contracts.DataFactsJson.WithheldMarked : null,
            Reason = reason,
        };

        if (eventTime.OverView)
        {
            return declared
                ? result with { DataAsOf = Fact(result.RowsMoved, 0, null, false, "the written pipeline is a view, which pz does not read again") }
                : result;
        }

        try
        {
            var relation = $"staging.{Pz.DuckDb.ArrowInterop.QuoteQualified(sink.Output.Input)}";
            var probe = await Checks.EventTimeProbe.RunAsync(ctx, sink.Output.Input, eventTime.Column, relation, ct)
                .ConfigureAwait(false);
            if (probe.Problem is { } problem)
            {
                return declared ? result with { DataAsOf = Fact(probe.Rows, probe.Rows - probe.NonNull, null, probe.Withheld, problem) } : result;
            }

            return result with { DataAsOf = Fact(probe.Rows, probe.Rows - probe.NonNull, probe.Latest, probe.Withheld, null) };
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return declared
                ? result with { DataAsOf = Fact(result.RowsMoved, 0, null, false, "the newest event time could not be read") }
                : result;
        }
    }

    private static readonly Profiling.ProfileCollector DefaultProfiler = new();

    /// <summary>Profiles the table a succeeded SourceLoad or table-materialized Pipeline left in staging, for a node that
    /// opted in. Runs after the node's own work and is bounded and failure-proof (see
    /// <see cref="Profiling.ProfileCollector"/>), so the node's result is unchanged but for the profile.</summary>
    private static async Task<NodeResult> ProfileAsync(DagNode node, RunContext ctx, NodeResult result, CancellationToken ct)
    {
        if (result.Status != NodeStatus.Success || node.Kind is not (NodeKind.SourceLoad or NodeKind.Pipeline))
        {
            return result;
        }

        var collector = ctx.ProfileCollector ?? DefaultProfiler;
        if (await collector.CollectAsync(node, ctx.Profile, ctx.Duck, ct, ctx.Secrets).ConfigureAwait(false) is not { } profile)
        {
            return result;
        }

        // Profile cells are row values, like a check's samples: a run secret among them is masked.
        profile = NodeDiagnostics.MaskSecrets(profile, ctx.Secrets);
        var marks = ctx.ProjectMarks ?? new Pz.Engine.Preview.ProjectMarks(
            Pz.Engine.Preview.PreviewTarget.MarksOf(node, Pz.Engine.Preview.ActorKind.Human),
            Pz.Engine.Preview.PreviewTarget.MarksOf(node, Pz.Engine.Preview.ActorKind.Ai));
        var redacted = marks.Redacted.ToHashSet(StringComparer.OrdinalIgnoreCase);
        // A column marked redact anywhere in the project, or hidden by any policy rule, keeps its counts only in what
        // the run records: it may be the same values passed through a pipeline that does not mark it again.
        profile = profile with
        {
            Columns = [.. profile.Columns.Select(c => c.Withheld is null
                    && (redacted.Contains(c.Name) || ctx.CheckSamples?.HiddenByPolicy([node.Name, node.Label], c.Name) == true)
                ? c with { Min = null, Max = null, P50 = null, Mean = null, TopK = null, Withheld = Pz.Contracts.NodeProfileColumn.WithheldRedacted }
                : c)],
            // What was marked when the run compiled: a later reader withholds these even if the marks have since gone.
            Marked = marks.All,
            MarkedRedacted = marks.Redacted,
        };
        ctx.Events.SafeProfileComputed(node, profile);
        return result with { Profile = profile };
    }

    private async Task<NodeResult> ExecuteWithRetriesAsync(
        DagNode node, RunContext ctx, StrongBox<int> attempts, CancellationToken ct)
    {
        var nodeSpan = Activity.Current;
        ctx.Events.SafeNodeStarted(node);
        ctx.FactsFor(node.Id).MarkNodeStart();
        var stopwatch = Stopwatch.StartNew();
        var executor = ExecutorOverride?.Invoke(node.Kind) ?? Resolve(node.Kind);

        // A non-null ctor policy is an explicit override (tests, callers that
        // want one policy for everything); otherwise the node's owning source/sink instance decides.
        var policy = _policyOverride ?? RetryPolicyResolver.Resolve(node);

        var breaker = ctx.Breakers?.For(node);

        var attempt = 1;
        var openWaits = 0;
        while (true)
        {
            var ticket = 0L;
            if (breaker is not null)
            {
                while (!breaker.TryEnter(out var retryIn, out ticket))
                {
                    if (++openWaits > MaxOpenWaits)
                    {
                        return BreakerOpenResult(node, stopwatch, retryIn);
                    }

                    // Same non-attempt-consuming wait as the retry backoff below: an OperationCanceledException
                    // from this delay (e.g. the run being cancelled mid-wait) must propagate uncaught.
                    await _delay(retryIn, ct).ConfigureAwait(false);
                }
            }

            try
            {
                // Published before the call, not after: the executor reads it while running, to tell a
                // connector which attempt at this write it is looking at.
                ctx.Attempts[node.Id] = attempt;
                attempts.Value = attempt;
                // Stage times and the tier describe the attempt that produced the result, not a failed earlier one.
                ctx.FactsFor(node.Id).Reset();
                // The ambient handle encloses the whole attempt, timeout wrapper included, so partition pump
                // tasks started inside inherit it; it is not reset between attempts, so retries sum.
                using var stats = node.Kind is NodeKind.SourceLoad or NodeKind.SinkWrite
                    ? ConnectorStats.Use(ctx.RemoteFor(node.Id))
                    : null;
                var inner = await ExecuteAttemptAsync(executor, node, ctx, attempt, ct).ConfigureAwait(false);
                breaker?.RecordSuccess(ticket);
                return inner with { Duration = stopwatch.Elapsed };
            }
            catch (OperationCanceledException)
            {
                // Propagates uncaught: the dispatcher must be able to distinguish cancellation from a
                // genuine node failure, so this is never turned into a Failed NodeResult, retried, or
                // otherwise swallowed.
                throw;
            }
            catch (NodeUnresponsiveException)
            {
                // A statement about the run, not only this node: the dispatcher must see it as thrown.
                breaker?.RecordTransientFailure(ticket, null);
                throw;
            }
            catch (NodeTimedOutException ex)
            {
                // The instance is evidently unhealthy, which is the breaker's business; but the attempt
                // is not retried here. A cancelled SourceLoad's staging table is dropped once the DuckDB
                // connection is free, which may be after the attempt returns, so a second attempt in this
                // run could collide with what the cancelled one left. `pz retry` starts from a fresh
                // staging database.
                breaker?.RecordTransientFailure(ticket, null);
                ctx.DeliveryFailures.TryRemove(node.Id, out var delivery);
                return NodeResult.Failed(node, ex.Error, stopwatch.Elapsed, delivery);
            }
            catch (CodedNodeFailureException ex)
            {
                ctx.DeliveryFailures.TryRemove(node.Id, out var delivery);
                return NodeResult.Failed(node, ex.Error, stopwatch.Elapsed, delivery);
            }
            catch (PzConnectorException ex) when (ex.IsTransient && attempt < policy.MaxAttempts)
            {
                breaker?.RecordTransientFailure(ticket, ex.RetryAfter);

                var delayDuration = policy.ComputeDelay(attempt, ex.RetryAfter, _jitter);

                // Defensive: ex.Message is a connector-authored string, but nothing
                // stops a connector from echoing a raw engine error (e.g. wrapping a DuckDB
                // parser/binder failure) into it -- exactly the "LINE <n>: ..." verbatim-statement-echo
                // shape SanitizeEngineMessage exists to strip (see SourceLoadExecutor/SinkWriteExecutor's
                // native-path usage). RetryScheduled's `reason` reaches NDJSON/console verbatim, so it
                // must never carry an unsanitized message through to those sinks.
                var reason = NativeStatementRedactor.SanitizeEngineMessage(ex.Message);
                if (ctx.Secrets is { } secrets)
                {
                    reason = NativeStatementRedactor.MaskSecrets(reason, secrets);
                }
                ctx.Events.SafeRetryScheduled(node, attempt, policy.MaxAttempts, delayDuration, reason);
                nodeSpan?.AddEvent(new ActivityEvent("retry_scheduled", tags: new ActivityTagsCollection
                {
                    ["attempt"] = attempt,
                    ["max_attempts"] = policy.MaxAttempts,
                    ["delay_ms"] = (long)delayDuration.TotalMilliseconds,
                    ["exception.type"] = ex.GetType().Name,
                    ["pz.error.code"] = NodeSpanTags.SafeCode(ex.Code),
                }));

                // Not wrapped in try/catch: an OperationCanceledException from the backoff wait (e.g. the
                // run being cancelled mid-delay) must propagate exactly like one from the node itself,
                // never surface as a Failed NodeResult.
                await _delay(delayDuration, ct).ConfigureAwait(false);
                attempt++;
            }
            catch (PzConnectorException ex) when (ex.IsTransient)
            {
                // Attempts exhausted, but still a transient failure: report it to the breaker exactly
                // like the retry-eligible case above, just without a scheduled retry to follow.
                breaker?.RecordTransientFailure(ticket, ex.RetryAfter);
                return TerminalFailure(node, ctx, stopwatch, ex);
            }
            catch (Exception ex)
            {
                // Non-transient (or a foreign exception entirely): no breaker interaction -- only
                // PzConnectorException.IsTransient failures are the breaker's concern.
                return TerminalFailure(node, ctx, stopwatch, ex);
            }
        }
    }

    /// <summary>One attempt, bounded by <c>engine.node_timeout</c> when one is set. The attempt runs on
    /// its own token so the timeout can cancel it without cancelling the run. Awaiting the executor
    /// alone would not be a bound at all — the hang this exists for is a call that never looks at its
    /// token — so the executor is raced against the timer, and again against <see cref="StopGrace"/>
    /// after being cancelled. With no timeout configured the executor gets the run token itself.</summary>
    private async Task<NodeResult> ExecuteAttemptAsync(
        INodeExecutor executor, DagNode node, RunContext ctx, int attempt, CancellationToken ct)
    {
        if (ctx.NodeTimeout is not { } timeout)
        {
            return await executor.ExecuteAsync(node, ctx, ct).ConfigureAwait(false);
        }

        // Not `using`: if the work is abandoned below it still holds this token, and disposing a source
        // whose token is in use can throw into code that is already misbehaving.
        var attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var timerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var work = executor.ExecuteAsync(node, ctx, attemptCts.Token);

        if (await Task.WhenAny(work, _delay(timeout, timerCts.Token)).ConfigureAwait(false) == work)
        {
            timerCts.Cancel();
            attemptCts.Dispose();
            return await work.ConfigureAwait(false);
        }

        // The timer also ends when the run itself is cancelled; that is a cancellation, not a timeout.
        ct.ThrowIfCancellationRequested();
        attemptCts.Cancel();

        if (await Task.WhenAny(work, _delay(StopGrace, timerCts.Token)).ConfigureAwait(false) != work)
        {
            ct.ThrowIfCancellationRequested();
            _ = work.ContinueWith(static t => _ = t.Exception, TaskContinuationOptions.OnlyOnFaulted);
            throw new NodeUnresponsiveException(new PzError(PzErrorCode.NodeUnresponsive,
                $"node '{node.Name}' exceeded engine.node_timeout ({FormatDuration(timeout)}) on attempt {attempt}, " +
                $"was cancelled, and did not stop within {FormatDuration(StopGrace)}; the rest of the run is " +
                "cancelled because the abandoned work may still hold the run's DuckDB connection or a connector handle.",
                null, null,
                "something under this node ignores cancellation — report it against the connector; " +
                "`pz retry` reruns the node and everything skipped behind it"));
        }

        timerCts.Cancel();
        attemptCts.Dispose();
        if (work.IsCompletedSuccessfully)
        {
            return await work.ConfigureAwait(false); // finished in the instant between the timer and the cancel
        }

        _ = work.Exception; // observed: how a cancelled attempt unwound is not the failure being reported
        ct.ThrowIfCancellationRequested();
        throw new NodeTimedOutException(new PzError(PzErrorCode.NodeTimedOut,
            $"node '{node.Name}' exceeded engine.node_timeout ({FormatDuration(timeout)}) on attempt {attempt} and was cancelled.",
            null, null,
            "raise engine.node_timeout in project.yml if this node is legitimately that slow, otherwise check " +
            "what it was waiting on; `pz retry` reruns it"));
    }

    private sealed class NodeTimedOutException(PzError error) : Exception(error.Message)
    {
        public PzError Error { get; } = error;
    }

    /// <summary>Config-style (`45m`, `90s`), so the message shows the value the way project.yml spells it.</summary>
    private static string FormatDuration(TimeSpan value) => value switch
    {
        _ when value.Ticks % TimeSpan.TicksPerDay == 0 => $"{value.Ticks / TimeSpan.TicksPerDay}d",
        _ when value.Ticks % TimeSpan.TicksPerHour == 0 => $"{value.Ticks / TimeSpan.TicksPerHour}h",
        _ when value.Ticks % TimeSpan.TicksPerMinute == 0 => $"{value.Ticks / TimeSpan.TicksPerMinute}m",
        _ when value.Ticks % TimeSpan.TicksPerSecond == 0 => $"{value.Ticks / TimeSpan.TicksPerSecond}s",
        _ => $"{value.TotalMilliseconds.ToString("0.###", CultureInfo.InvariantCulture)}ms",
    };

    /// <summary>A raw/foreign exception's ex.Message may echo a raw engine error verbatim (a connector wrapping a DuckDB
    /// parser/binder failure), and this terminal wrap is the message run_results.json/NDJSON ultimately
    /// surface, so it must never carry that unsanitized text through. A Pz-family exception (see
    /// <see cref="MessageRedaction.Redact(Exception)"/>'s trust boundary doc) is passed through unredacted
    /// instead, since its message is already developer-authored and sanitized at the native site before
    /// wrapping.</summary>
    private static NodeResult TerminalFailure(DagNode node, RunContext ctx, Stopwatch stopwatch, Exception ex)
    {
        // Consume (TryRemove) the executor's delivery side-band so the one
        // terminal Failed result carries it; removal also keeps a later unrelated failure of a
        // different node from ever seeing stale state.
        ctx.DeliveryFailures.TryRemove(node.Id, out var delivery);
        if (ex is CursorTypeMismatchException mismatch)
        {
            return NodeResult.Failed(node, mismatch.Error, stopwatch.Elapsed, delivery) with { ErrorClass = FailureClass.Engine };
        }

        // Guidance is derived from the REDACTED message, never the raw
        // exception -- this wrap is exactly the trust boundary described above, and the appended strings
        // are developer-authored constants, so nothing unsanitized can re-enter through them.
        var redacted = MessageRedaction.Redact(ex);
        var message = NodeFailureGuidance.Annotate(redacted);
        var hint = NodeFailureGuidance.NextStepFor(redacted);
        if (node.Kind == NodeKind.SourceLoad && CursorTypeGuard.HandSetNote(node, ctx) is { } note)
        {
            message += $"\n\npz: {note}";
            hint = hint is null ? note : $"{hint}; {note}";
        }

        // The legacy message keeps every byte it had; the diagnostic keeps the parts apart, with the pipeline line
        // DuckDB pointed at when PipelineExecutor could map it back.
        PzSpan? range = ctx.FailureLocations.TryRemove(node.Id, out var span) ? span : null;
        // Every node's diagnostic masks the run's secret set. Only a node whose failure comes from SQL DuckDB ran over
        // staged data (a pipeline, a check) also keeps its other literals: everything secret that text can hold came
        // from the project, and the set holds all of it. A read or a write can echo a credential a connector minted
        // at run time (an OAuth token, a SAS) that no project value names, so it keeps every literal masked too.
        var keepLiterals = node.Kind is NodeKind.Pipeline or NodeKind.Check;
        var diagnostic = new NodeDiagnostic(MessageRedaction.ForDiagnostic(ex, ctx.Secrets, keepLiterals), hint,
            FailureRetryability.FileOf(node), range?.Start.Line, range)
        {
            Retryable = FailureRetryability.SaysTransient(ex) ? true : null,
        };
        var error = new PzError(PzErrorCode.NodeFailed, message, null, null, null);
        return NodeResult.Failed(node, error, stopwatch.Elapsed, delivery) with
        {
            ErrorClass = FailureClass.Classify(ex),
            Diagnostic = diagnostic,
        };
    }

    /// <summary>The bounded give-up path (PZ0506): the breaker for <paramref name="node"/>'s owning
    /// instance stayed Open (or HalfOpen-but-denied) through every one of <see cref="MaxOpenWaits"/> gate
    /// waits -- the connector was never invoked for this attempt at all.</summary>
    private static NodeResult BreakerOpenResult(DagNode node, Stopwatch stopwatch, TimeSpan retryIn)
    {
        var instanceKey = InstanceKey.For(node) ?? "unknown";
        var error = new PzError(PzErrorCode.BreakerOpen,
            $"circuit breaker for instance '{instanceKey}' is open (cool-down {FormatRetryIn(retryIn)}); the connector was not invoked.",
            null, null,
            "the connector's circuit breaker is open; retry with 'pz retry' after the cool-down, or raise engine.breaker thresholds");
        return NodeResult.Failed(node, error, stopwatch.Elapsed);
    }

    /// <summary>Renders config-style seconds (`120s`), not <see cref="TimeSpan"/>'s
    /// default `ToString()` (`00:01:00`) -- mirrors <c>ConsoleRenderer.FormatCoolDown</c>'s derivation
    /// from <see cref="Pz.Diagnostics.Events.BreakerStateChangedEvent.CoolDownMs"/> (whole seconds print
    /// bare; a sub-second remainder keeps up to 3 decimal places).</summary>
    private static string FormatRetryIn(TimeSpan retryIn) =>
        $"{retryIn.TotalSeconds.ToString("0.###", CultureInfo.InvariantCulture)}s";

    private INodeExecutor Resolve(NodeKind kind) => kind switch
    {
        NodeKind.SourceLoad => _sourceLoad,
        NodeKind.Pipeline => _pipeline,
        NodeKind.Check => _check,
        NodeKind.SinkWrite => _sinkWrite,
        _ => throw new NotSupportedException($"no executor registered for node kind '{kind}'"),
    };
}
