using System.Diagnostics;
using System.Globalization;
using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Otel;
using Pz.Diagnostics.Rendering;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Events;
using Pz.Host.Policy;
using Pz.Engine.Execution;
using Pz.Engine.Planning;
using Pz.Engine.Preview;
using Pz.Engine.Resilience;
using Pz.Engine.State;
using Pz.Engine.Validation;
using Pz.PackageManagement.Hosting;

namespace Pz.Host;

/// <summary>One run: the dry-compile and selection that precede it, then the run itself. What the run has to say
/// besides errors is a <see cref="HostMessage"/>, recorded in order and handed to the session's message sink at
/// the moment it is raised; nothing here writes to a console.</summary>
internal sealed class RunExecutor(PzHost pzHost, Action<HostMessage>? onMessage)
{
    /// <summary>The renderer pump gets this long to drain whatever events are still buffered on the bus
    /// after <see cref="RunEventBus.Complete"/> before the process moves on --
    /// a hung terminal/renderer must never hang `pz run` itself.</summary>
    private static readonly TimeSpan RendererDrainTimeout = TimeSpan.FromSeconds(5);

    private readonly List<HostMessage> _messages = [];
    private readonly Lock _noticeGate = new();
    private string? runIdMade;

    internal static async Task<HostResult<RunOutcome>> ExecuteAsync(
        ProjectSession session, CompiledProject compiled, RunRequest request, RunObserver? observer,
        CancellationToken ct)
    {
        var executor = new RunExecutor(session.Host, session.OnMessage);
        try
        {
            return await executor.PrepareAndRunAsync(session, compiled, request, observer, ct).ConfigureAwait(false);
        }
        // An unexpected exception escaping the execute phase (disk full, permission errors, an
        // orchestrator-level bug that still manages to throw, etc.) must never surface as a raw stack trace
        // to the user. EngineFailureMapper fingerprints the three diagnosable local I/O shapes
        // (PZ0531/PZ0532/PZ0533); anything else stays the generic PZ0500. A cancellation the caller asked
        // for is the caller's to report.
        //
        // `pz retry` has always answered the state backend's own failures (PZ0125 credentials, PZ0518 unreachable,
        // PZ0519 schema), which are config errors with a code and a next step, as a refusal; `pz run` and `pz test`
        // never wrapped them, so the same exception there is fatal.
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            return ex is PzConfigException config && request.Retry is not null
                ? executor.Result(new RunOutcome(executor.runIdMade, RunExit.Refused, null, []) { Escaped = true }, [config.Error])
                : executor.Result(
                    new RunOutcome(executor.runIdMade, RunExit.Fatal, null, []) { Escaped = true },
                    [EngineFailureMapper.Map(ex)]);
        }
    }

    private WriteBudget? writeBudget;
    private PolicyScope? policyScope;

    // What a failure's diagnostic message masks; null masks every literal.
    private RunSecrets? secrets;

    private async Task<HostResult<RunOutcome>> PrepareAndRunAsync(
        ProjectSession session, CompiledProject compiled, RunRequest request, RunObserver? observer,
        CancellationToken ct)
    {
        var project = compiled.Project;
        var fullDag = compiled.Dag;
        var phases = session.Phases;
        IReadOnlySet<NodeId>? selection;
        ReuseManifest? reuse = null;
        IReadOnlyList<NodeResult>? carriedForward = null;
        if (request.Mode == RunMode.Sandbox && SandboxRequestError(request) is { } refusal)
        {
            return Result(new RunOutcome(null, RunExit.Refused, null, []), [refusal]);
        }

        var policy = RunPolicy.For(request.Mode, request.Slice);
        if (request.Retry is { } retry)
        {
            // The plan already dry-compiled and chose what to run; load, compile and plan are untimed here, as
            // they are for a test.
            selection = retry.Selection;
            reuse = retry.Reuse;
            carriedForward = retry.CarriedForward;
        }
        else if (policy.ChecksOnly)
        {
            // Same implicit pre-run dry-compile (validation tier 4) -- a broken pipeline is rejected before any
            // real run starts, never as a node failure inside one. Untimed, like the rest of a test's setup.
            var dry = await SqlDryCompiler.RunAsync(fullDag, project.Extensions, ct).ConfigureAwait(false);
            if (dry.Errors.Count > 0)
            {
                return Result(new RunOutcome(null, RunExit.Refused, null, []), dry.Errors);
            }

            IReadOnlySet<NodeId>? selectFilter;
            try
            {
                selectFilter = RunSelection.Resolve(fullDag, request.Select);
            }
            catch (PzValidationException ex)
            {
                return Result(new RunOutcome(null, RunExit.Refused, null, []), ex.Errors);
            }

            // Only Check nodes, plus whatever ancestors they need (their owning pipeline and, transitively, its
            // sources) -- never sinks: a check has no descendants, and selection expansion only pulls in ancestors.
            var checkIds = fullDag.Nodes
                .Where(n => n.Kind == NodeKind.Check)
                .Where(n => selectFilter is null || selectFilter.Contains(n.Id))
                .Select(n => n.Id)
                .ToHashSet();
            if (checkIds.Count == 0)
            {
                return Result(
                    new RunOutcome(null, RunExit.NothingToRun, null, []) { Note = "no checks defined" }, []);
            }

            selection = checkIds;
        }
        else
        {
            phases ??= new RunPhaseClock(TimeProvider.System);

            // Tier 4 (implicit pre-run): SQL dry-compile against contract-derived empty
            // tables in a throwaway DuckDB session, run before the real staging session ever opens (so
            // a rejection here creates no `.pz/runs/` directory). Quiet on success -- unlike `pz
            // validate`, `pz run` reports only errors, never the undeclared-dataset/skip notices.
            using (phases.Begin(RunPhaseClock.Validate))
            {
                var dry = await SqlDryCompiler.RunAsync(fullDag, project.Extensions, ct).ConfigureAwait(false);
                if (dry.Errors.Count > 0)
                {
                    return Result(new RunOutcome(null, RunExit.Refused, null, []), dry.Errors);
                }

                try
                {
                    selection = RunSelection.Resolve(
                        fullDag, request.Names, request.Select, request.All, gateBareMultiFlow: true);
                }
                catch (PzValidationException ex)
                {
                    return Result(new RunOutcome(null, RunExit.Refused, null, []), ex.Errors);
                }
            }
        }

        if (PlanGate.Check(session, fullDag, selection, request) is { Count: > 0 } gateErrors)
        {
            return Result(new RunOutcome(null, RunExit.Refused, null, []), gateErrors);
        }

        // Counts what a real run hands to its sinks; a sandbox writes nothing real and a test writes nothing.
        writeBudget = request.Mode == RunMode.Run ? PlanGate.BudgetOf(session.Policy) : null;
        policyScope = session.Policy;
        secrets = session.Secrets(project, fullDag);

        return await ExecuteRunCoreAsync(
            project, fullDag, session.ProjectDir, selection, request.FailFast, request.NoLockCheck, ct,
            request.DrainTimeout, observer, request.Telemetry ?? TelemetryOptions.Off, request.TraceParent,
            request.TraceState, request.FullRefresh, reuse, carriedForward, phases, request.LogSql,
            policy, request).ConfigureAwait(false);
    }

    private async Task<HostResult<RunOutcome>> ExecuteRunCoreAsync(
        PzProject project, CompiledDag fullDag, string projectDir, IReadOnlySet<NodeId>? selection, bool failFast,
        bool noLockCheck, CancellationToken ct,
        TimeSpan? drainTimeout, RunObserver? observer, TelemetryOptions otelOptions,
        string? traceParentRaw, string? traceStateRaw,
        bool fullRefresh, ReuseManifest? reuse, IReadOnlyList<NodeResult>? carriedForward,
        RunPhaseClock? phases, bool logSql, RunPolicy policy, RunRequest request)
    {
        // A read-only run reads every cdc dataset as a plain snapshot, before planning, so no node of it ever
        // reaches a replication slot: opening one to poll would confirm a position, and a first-run snapshot
        // would create or drop one.
        // What the project declared, for the change report: the real sinks and the real read shapes.
        var declaredDag = request.Mode == RunMode.Sandbox ? fullDag : null;
        if (policy.SnapshotCdc)
        {
            fullDag = ReadOnlyRun.AsSnapshots(fullDag);
        }

        // Sortable, unique-enough-for-a-local-tool run identity. Runtime identity, not
        // compile output — golden/determinism rules do not apply here.
        var runId =
            $"{DateTimeOffset.UtcNow.ToString("yyyyMMddTHHmmssfff", CultureInfo.InvariantCulture)}Z-" +
            $"{Random.Shared.Next(0, 0x10000):x4}";
        runIdMade = runId;
        // Every metric point this run records carries pz.run.id (Azure Monitor drops resource attributes on metrics).
        using var runMetrics = PzMeters.BeginRun(runId);
        var startedAt = DateTimeOffset.UtcNow;
        var paths = new RunPaths(
            projectDir, runId, policy.RedirectSinks ? RunPaths.SandboxRoot : RunPaths.RunsRoot);
        if (policy.RedirectSinks)
        {
            // Sandbox runs are kept apart from the project's run retention: the newest few stay (this run is the
            // last of them), a directory a live process holds is never touched.
            SandboxRetention.Sweep(projectDir, SandboxRetention.KeepLast - 1, dryRun: false);
        }

        Directory.CreateDirectory(paths.RunDir);

        // Hold an exclusive OS lock on this run dir for the run's lifetime, so a concurrent `pz clean`
        // skips it instead of deleting a live staging DB. The OS
        // releases it even on SIGKILL, so a crashed run's directory becomes sweepable with no heuristic.
        // `pz retry` reaches this same seam through ExecuteRun, so both verbs are covered here.
        using var runDirLock = RunDirLock.Acquire(paths.RunDir);

        // A sandbox writes its sinks nowhere but its own database: the retarget happens here, before the registry,
        // the planner and the orchestrator exist, so no real sink connector is ever opened.
        if (policy.RedirectSinks)
        {
            fullDag = SandboxRun.Redirect(fullDag, paths.RunDir);
        }

        // Every run-time note routes through Notice(), the one seam that records it and hands it to the
        // session's message sink at the moment it is raised: a front end decides where it goes (json mode's
        // "every stdout line parses as JSON" contract, and a front end with no console at all, are its
        // concern), so a fault that makes a note fire -- the state-backend note, the corrupt-state notice,
        // the watermark/sync persist-failure notes -- is never invisible to an agent reading the result.
        // The RunContext callback below fires from executor threads, so concurrent nodes can raise notices
        // at once; Notice() serializes them.

        // The caller wires the OTel providers up before the run starts and disposes (flushes) them after it
        // returns, which is AFTER the run summary is emitted below and after the connector hosts (declared
        // later, so disposed earlier) have shut down. With telemetry off nothing is registered, so
        // PzActivitySource/PzMeters emission in the engine stays the documented zero-cost no-op.

        // Root span for the whole run, from here through finalize. Opened before the connector hosts
        // spawn so every RPC the plan phase issues (handshake, configure, plan) joins this trace rather
        // than starting one of its own; RunOrchestrator parents each node span on it. A caller's
        // TRACEPARENT makes this span a child in the caller's trace (see ResolveTraceParent).
        var traceParent = RunTrace.ResolveTraceParent(traceParentRaw, traceStateRaw, out var traceParentNote);
        phases ??= new RunPhaseClock(TimeProvider.System);
        using var runActivity = RunTrace.StartRunActivity(traceParent, phases.StartedAt);
        // Declared after the run span so it disposes first, while the span is still open.
        using var runSpan = new RunSpanGuard(runActivity, phases);
        phases.AttachRunSpan(runActivity);
        runActivity?.SetTag("pz.run.id", runId);
        runActivity?.SetTag("pz.run.project", project.Name);

        // Only worth saying when telemetry is on: with no endpoint, TRACEPARENT changes nothing.
        if (traceParentNote is not null && otelOptions.IsOn) Notice(traceParentNote);

        // Resolve the configured backend (local files or SQL Server) and — for SQL Server — ensure the
        // state schema is at the version this build expects, BEFORE any node executes: PZ0518
        // (unreachable)/PZ0519 (schema
        // mismatch) must surface here, in the run's load phase, not as a surprise at the first
        // watermark write deep inside node execution.
        StateStores backends;
        try
        {
            backends = pzHost.OpenState(project, projectDir, runId, ct);
            // A test never migrates (or creates) the shared schema: that would change it for every other pz
            // reading the store. It refuses a store that is not at this build's version instead.
            if (policy.ReadOnlyState)
            {
                backends.RequireCurrentSchema();
            }
            else
            {
                backends.EnsureSchema();
            }
        }
        catch (PzConfigException ex)
        {
            return Failed(runId, [ex.Error]);
        }

        // The value is ambient by design when it comes from the environment, so its provenance is printed
        // rather than hidden. Silent for the common case (no `state:` block at all -> BackendSource
        // "default"): a project with no state: block must keep its output byte for byte.
        if (project.State.BackendSource != "default")
        {
            Notice($"state backend: {backends.Description}");
        }

        var duckOptions = project.Engine.DuckDb is { } cfg
            ? new DuckOptions(cfg.MemoryLimit, cfg.Threads, cfg.TempDirectory)
            : null;

        await using var duck = DuckSession.Open(paths.StagingDbPath, duckOptions);
        // Loaded once, before any node: the run shares this one session, so every pipeline sees the same
        // extensions whatever order they are dispatched in.
        var extensions = await DuckExtensions.LoadAsync(duck, project.Extensions, ct);
        if (extensions.Errors.Count > 0)
        {
            return Failed(runId, extensions.Errors);
        }

        await duck.ExecuteAsync("create schema if not exists staging", ct);
        // Before any node runs, so a node that later fails is listed and a preview of it answers
        // "relation missing" rather than "unknown node".
        await PreviewIndex.WriteAsync(duck, fullDag, project.Pipelines, ct);

        var connectorLog = new ConnectorLogRelay(Notice, secrets);

        ConnectorRegistry registry;
        ConnectorHosts? host;
        try
        {
            using (phases.Begin(RunPhaseClock.RestoreCheck))
            {
                (registry, host) = await pzHost.OpenRegistryAsync(
                    project, projectDir,
                    new RegistryOptions(
                        noLockCheck, policy.RedirectSinks ? null : runId, otelOptions.ToHostTelemetry(runId), connectorLog.Log,
                        Emit), ct);
            }
        }
        catch (PzValidationException ex)
        {
            return Failed(runId, ex.Errors);
        }

        await using var connectorHost = host;

        ExecutionPlan plan;
        try
        {
            using (phases.Begin(RunPhaseClock.Plan))
            {
                // The sandbox sink is native-only, which engine.force_universal refuses (PZ0312): a sandbox plans
                // without it and says so in the report.
                plan = await new ExecutionPlanner(registry)
                    .PlanAsync(fullDag, !policy.RedirectSinks && project.Engine.ForceUniversal, ct, project.Engine,
                        RunOrchestrator.EffectiveNodeIds(fullDag, selection));
            }
        }
        catch (PzValidationException ex)
        {
            return Failed(runId, ex.Errors, ex.IsFatal);
        }

        // plan.json describes the last `pz run`/`pz plan`; nothing in a test reads it, so a test leaves it alone.
        if (policy.WritePlanJson)
        {
            PlanWriter.Write(plan, Path.Combine(projectDir, ".pz", "target"),
                EffectCalculator.Items(fullDag.Nodes.Where(n => n.Kind != NodeKind.Check)));
        }

        // SnapshotRunEvents keeps its first-class callback position (registered directly, never only a
        // bus subscriber) so the persisted run-artifact snapshot never depends on the bus or a renderer
        // being alive. RunEventPublisher is the second CompositeRunEvents target, mapping the same
        // callbacks onto the bus for whichever renderer --log-format selected. Writes go through
        // backends.Artifacts (Local or SQL).
        var startedAtIso = ArtifactTimestamp.Render(startedAt.UtcDateTime);
        // A sandbox keeps its run artifacts on local disk under its own root, whatever backend holds the real
        // run history: nothing of it may reach a remote store.
        IRunArtifactStore artifacts = policy.RedirectSinks
            ? new LocalRunArtifactStore(projectDir, root: RunPaths.SandboxRoot)
            : backends.Artifacts;
        var snapshotEvents = new SnapshotRunEvents(artifacts, runId, startedAtIso, policy.RunKind,
            onWarning: Advisory);
        var bus = new RunEventBus();
        var publisher = new RunEventPublisher(bus, runId, TimeProvider.System, phases,
            policy.RedirectSinks ? "sandbox" : null, policy.SliceRows,
            request.ApprovedPlan is { } approvedPlan ? PlanGate.Normalize(approvedPlan) : null);
        var events = new CompositeRunEvents(snapshotEvents, publisher);
        connectorLog.Events = events;

        IEventRenderer baseRenderer = observer is not null ? observer.CreateRenderer() : new NullRenderer();
        // A configured event sink (state.events: true on a remote backend) fans in alongside
        // whatever --log-format selected; state.events: false (the default) leaves the renderer
        // untouched, so run_events persistence is opt-in even when the rest of state is remote.
        var eventSink = !policy.RedirectSinks && backends.Events is { } sqlSink ? new SqlEventRenderer(sqlSink) : null;
        IEventRenderer renderer = eventSink is not null
            ? new CompositeEventRenderer(baseRenderer, eventSink)
            : baseRenderer;
        var warnings = new RunWarningCollector();
        renderer = new WarningTap(renderer, warnings);
        var pump = new RendererPump(bus, renderer);

        // engine.batch_bytes overrides BatchOptions.Default's 32MB target for
        // every batch-producing site the RunContext-carrying executors touch; absent -> null -> Default.
        var batchOptions = project.Engine.BatchBytes is { } batchBytes ? new BatchOptions(batchBytes) : null;

        // Per-project watermark store -- shared by SourceLoadExecutor's read side (via
        // runCtx.Watermarks) and this method's own advancement pass at the very end. The corrupt-file
        // notice routes through the same "note: " convention as DagCompiler's compile notices above.
        // Backend-resolved (local files or SQL Server).
        var watermarkStore = backends.Watermarks;

        // Per-project sync-state store -- shared by SourceLoadExecutor's read side (via
        // runCtx.SyncState) and this method's own advancement pass alongside WatermarkAdvancement below.
        // Backend-resolved, same as watermarkStore.
        var syncStateStore = backends.SyncState;

        // engine.breaker: absent -> null -> KindDispatchingExecutor's gate is a no-op
        // (RunContext.Breakers' documented default). onStateChanged fans every
        // transition out through the same `events` composite (snapshot no-op + bus publisher) every other
        // IRunEvents callback in this method already uses -- `events` is constructed above, so it's ready
        // by the time this closure captures it.
        var breakers = project.Engine.Breaker is { } breakerConfig
            ? new BreakerRegistry(breakerConfig, TimeProvider.System,
                (instance, oldState, newState, trigger, coolDown) =>
                {
                    events.SafeBreakerStateChanged(instance, oldState, newState, trigger, coolDown);
                    runActivity?.AddEvent(new ActivityEvent("breaker.state_changed", tags: new ActivityTagsCollection
                    {
                        ["instance"] = instance,
                        ["old_state"] = oldState,
                        ["new_state"] = newState,
                        ["trigger"] = trigger,
                        ["cool_down_ms"] = (long)coolDown.TotalMilliseconds,
                    }));
                })
            : null;

        // ALWAYS constructed, unlike breakers -- budget-hint pacing must
        // work for gated connectors even when no rate_limit: appears anywhere in the project.
        var rateLimiters = new RateLimiterRegistry(TimeProvider.System);

        // A read-only run still compares against the stored baselines (so `fail` can fail it), but a first sight
        // or a reseed records nothing.
        var projectMarks = ProjectMarks.Of(project, fullDag);
        var runCtx = new RunContext(duck, registry, paths, events, plan, batchOptions, watermarkStore, fullRefresh,
            Notice, Breakers: breakers, Reuse: reuse, SyncState: syncStateStore,
            RateLimiters: rateLimiters, SchemaBaselines: policy.ReadOnlyState ? backends.Schemas.AsReadOnly() : backends.Schemas,
            OnSourceDrift: project.OnSourceDrift)
        {
            NodeTimeout = project.Engine.NodeTimeout,
            Secrets = secrets,
            CheckSamples = new Pz.Engine.Checks.CheckSampleMask(fullDag.Nodes, PolicyData.HiddenForAnyActor(policyScope), projectMarks.All),
            ProjectMarks = projectMarks,
            Profile = project.Profile,
            LogSql = logSql,
            SourceSliceRows = policy.SliceRows,
            WriteBudget = writeBudget,
            SandboxGuard = policy.RedirectSinks
                ? new SandboxSinkGuard(Path.Combine(projectDir, ".pz", RunPaths.SandboxRoot))
                : null,
        };

        // A carried-forward sink's facts were recorded under that run's marks: this run records them under its own.
        if (carriedForward is not null)
        {
            var byId = fullDag.Nodes.ToDictionary(n => n.Id);
            carriedForward = [.. carriedForward.Select(r => byId.TryGetValue(r.Id, out var n)
                ? Pz.Engine.Checks.DataFactsMask.Apply(r, n, runCtx.CheckSamples, runCtx.Secrets)
                : r with { CheckObserved = r.CheckObserved?.CountsOnly(), DataAsOf = r.DataAsOf?.CountsOnly() })];
        }

        var options = new RunOptions(project.Engine.Threads, failFast, selection, project.Name, carriedForward,
            runActivity);
        RunResult result;
        using (phases.Begin(RunPhaseClock.Execute))
        {
            result = await new RunOrchestrator(new KindDispatchingExecutor(), runCtx)
                .ExecuteAsync(fullDag, options, ct);
        }

        // Closed explicitly before the terminal snapshot; the using also closes it on any early exit.
        using var finalize = phases.Begin(RunPhaseClock.Finalize);
        var terminalStatus = StatusName(result.Status);
        runSpan.Complete(terminalStatus,
            result.Nodes.Count(n => n.Status == NodeStatus.Success),
            result.Nodes.Count(n => n.Status == NodeStatus.Failed),
            result.Nodes.Count(n => n.Status == NodeStatus.Skipped));

        // This snapshot deliberately persists the run's node results but NOT its terminal status: the
        // terminal write is the last thing this method does, after watermark and sync-state advancement
        // (see the end of this method).
        //
        // Stamping the terminal status here would stamp it seconds before finalization has actually
        // finished -- the retention sweep, a renderer drain of up to RendererDrainTimeout, renderer
        // disposal, and both state advancements all still lie ahead. A process death anywhere in that
        // window (SIGKILL, OOM kill, host eviction) would leave a durable run_results.json reading
        // "success" for a run whose watermarks were never advanced, and `pz retry` would then answer
        // "nothing to retry (run … succeeded)" with exit 0 -- reported successful and unrecoverable at
        // once, with the next `pz run` silently re-extracting from the stale watermark.
        //
        // Writing "running" here makes a crash during finalization indistinguishable from a crash during
        // node execution, which this codebase already handles deliberately and correctly: BuildRetryPlan
        // refuses a "running" prior run with PZ0503 ("prior run was interrupted … re-run 'pz run'") --
        // an honest, actionable outcome instead of a false success. Node-level crash safety is
        // unaffected: every NodeResult is durable at this exact point.
        snapshotEvents.TryWriteSnapshot(result.Nodes, "running");

        // Reclaim .pz/runs disk before the bus closes. Placed here
        // and not beside the watermark write below for one reason: bus.Complete() shuts the renderer pump
        // down, so a RetentionSweptEvent published after it is silently dropped. Retention persists no
        // state the watermark/sync advancements care about, so the two orderings are independent.
        //
        // Purge: false and OlderThan: null are the surface, not tunable defaults -- automatic retention is
        // staging-only, forever. The run that just finished is protected twice over: keep_last >= 1 (the
        // loader rejects 0, PZ0123) puts it at index 0 of the newest-first ordering, and its own RunDirLock
        // still marks it live, which RunRetention.Decide honors ahead of every other rule.
        //
        // A read-only run sweeps nothing: it must leave every earlier run as it found it.
        SweepOutcome? retentionOutcome = null;
        string? retentionNote = null;
        var sweptCount = 0;
        if (policy.Retention && project.Retention is { } retention)
        {
            try
            {
                // The store-aware overload --
                // byte-identical to the plain projectDir overload when backends.Artifacts is the local
                // store (that overload just constructs one of these itself), and what makes automatic
                // retention actually bound pz.runs/run_nodes/run_events growth when it resolved to SQL
                // Server (Purge is forced internally there, since a remote candidate never has a staging
                // database to partially clean).
                retentionOutcome = RunSweeper.Sweep(
                    projectDir,
                    backends.Artifacts,
                    new RetentionOptions(retention.KeepLast, OlderThan: null, Purge: false),
                    TimeProvider.System.GetUtcNow(),
                    dryRun: false);

                sweptCount = retentionOutcome.Decisions.Count(d => d.Action != SweepAction.Keep);
                // A sweep can fail every deletion it attempted (e.g. permission-denied on
                // every candidate) and still swept nothing and freed nothing -- gating on sweptCount/
                // TmpDirsSwept alone would silently drop the event and the console line in that case,
                // against this project's "no silent failures" philosophy. Failures.Count > 0 forces both
                // to fire even when nothing was actually reclaimed.
                if (sweptCount > 0 || retentionOutcome.TmpDirsSwept > 0 || retentionOutcome.Failures.Count > 0)
                {
                    // BytesFreed is staging-only per SweepOutcome's own shape -- tmp workdir
                    // bytes are the separate TmpBytesFreed field. The event (and the console line below)
                    // report the combined total per https://pipelinez.dev/events/'s bytesFreed contract ("including stale
                    // .pz/tmp workdirs"); `pz clean` gets away with BytesFreed alone only because it prints
                    // tmp bytes on their own separate report line.
                    bus.Publish(new RetentionSweptEvent(TimeProvider.System.GetUtcNow(), runId, sweptCount,
                        retentionOutcome.BytesFreed + retentionOutcome.TmpBytesFreed, retentionOutcome.Failures.Count));
                }
                else
                {
                    retentionOutcome = null;
                }
            }
            // This catch has no direct test: exercising it would need a test-only seam on ExecuteRun
            // (e.g. an injectable sweeper) solely to force RunSweeper.Sweep to throw. The discipline
            // mirrors the adjacent WatermarkAdvancement/SyncStateAdvancement catches below, which ARE
            // covered.
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Same non-fatal discipline as the watermark/sync advancements below: the data is
                // delivered; the housekeeping is not, and a full disk must never flip a successful run.
                // Deferred to the summary position (not raised here) for the same reason the success line is:
                // RendererPump is still draining node lines until the bus completes below, and json mode's
                // "every stdout line parses as JSON" contract must hold for this line too.
                retentionOutcome = null;
                // Bare text (no "note: " prefix): the prefix and the write both belong to Notice, which
                // is called at the deferred print site below so the printed bytes and their position
                // relative to the summary line are unchanged.
                retentionNote =
                    $"could not clean older runs ({MessageRedaction.Redact(ex)}); run pz clean to reclaim disk";
            }
        }

        // The change report is written before the bus closes (its event would be dropped after) and before the
        // terminal run-results snapshot: a report on disk implies the run finished, and a crash while it is built
        // still reads as a run that never completed.
        ChangeReport? report = null;
        if (policy.RedirectSinks && declaredDag is not null)
        {
            try
            {
                report = await BuildAndWriteReportAsync(
                    new ChangeReportInputs(runId, project.Name, declaredDag, result.Nodes, duck, registry, plan,
                        backends, policy.SliceRows!.Value, request.Samples, project.Engine.ForceUniversal,
                        TimeProvider.System.GetUtcNow(), policyScope, request.Actor, runCtx.ProjectMarks),
                    paths, result, bus, request.Compare, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Notice($"could not write the change report ({MessageRedaction.Redact(ex)})");
            }
        }

        // A real run records the columns each committed sink was fed, so a later sandbox run can say what a change
        // does to that output. A sink carried forward from a failed run wrote nothing here and keeps its record.
        if (!policy.ReadOnlyState && !policy.RedirectSinks && backends.SinkSchemas is { } sinkSchemas)
        {
            await RecordSinkSchemasAsync(fullDag, result.Nodes, duck, sinkSchemas, runId, ct);
        }

        // The bus's writer completes only after RunCompleted has been published, so every
        // event the renderer needs is already enqueued by the time we ask it to drain. A hung renderer
        // must never hang the process -- past the timeout we drop whatever is left with one stderr note.
        bus.Complete();
        var effectiveDrainTimeout = drainTimeout ?? RendererDrainTimeout;
        var drainWon = await Task.WhenAny(pump.Completion, Task.Delay(effectiveDrainTimeout)) == pump.Completion;
        if (!drainWon)
        {
            Advisory(
                $"renderer did not finish draining run events within {effectiveDrainTimeout.TotalSeconds:0.##}s; remaining output dropped");
        }

        switch (renderer)
        {
            case IAsyncDisposable asyncDisposableRenderer:
                await asyncDisposableRenderer.DisposeAsync();
                break;
            case IDisposable disposableRenderer:
                disposableRenderer.Dispose();
                break;
        }

        // SqlEventSink's own dispose-time events_dropped UPDATE silently no-ops if no pz.runs row exists
        // yet for this run -- an unenforced ordering invariant between two independently-constructed
        // components. Reading Dropped AFTER the dispose above (which just ran, as part of the
        // renderer/composite disposal) and folding it into one more snapshot makes the count durable
        // regardless of that ordering: this call is guaranteed to create the runs row if the sink's own
        // UPDATE could not.
        //
        // This intermediate write stays "running" like the one above (the terminal write is at the end
        // of the method), and the count is also carried forward into that terminal write so the last
        // snapshot never regresses Dropped back to null.
        long? eventsDropped = null;
        if (eventSink is not null)
        {
            eventsDropped = eventSink.Dropped;
            if (eventsDropped > 0)
            {
                // SqlEventSink's own circuit breaker/dispose deadline are what keep a dead or slow
                // store from hanging the run's shutdown -- the tradeoff is that some events may not
                // have reached it, and that must be visible rather than silent.
                Notice(
                    $"{eventsDropped} run event(s) could not be persisted to the SQL state store " +
                    $"({project.State.Schema}.run_events) before the run finished; run history there " +
                    "may be incomplete for this run");
            }

            snapshotEvents.TryWriteSnapshot(result.Nodes, "running", eventsDropped);
        }

        var succeeded = result.Nodes.Count(n => n.Status == NodeStatus.Success);
        var failed = result.Nodes.Count(n => n.Status == NodeStatus.Failed);
        var skipped = result.Nodes.Count(n => n.Status == NodeStatus.Skipped);
        // The summary is a message of its own kind: a front end whose stdout must stay machine-parseable
        // (json mode's contract is "every stdout line parses as JSON"; the run_completed NDJSON event
        // already carries this same summary) routes it, like the run-time notices, to a stream of its choosing.
        // paths.RunResultsPath names a file that is never written when backends.Artifacts is the SQL
        // store (state.artifacts: true on a remote backend) -- printing it unconditionally would point at
        // a file that does not exist. The local path is exactly right whenever LocalRunArtifactStore is
        // actually in use, including a remote backend with state.artifacts: false.
        var resultsLocation = artifacts is LocalRunArtifactStore
            ? paths.RunResultsPath
            : $"{project.State.Schema}.runs";
        Summary($"run {runId}: {succeeded} succeeded, {failed} failed, {skipped} skipped ({resultsLocation})");
        if (report is not null)
        {
            Summary($"change report: .pz/{RunPaths.SandboxRoot}/{runId}/{SandboxRun.ReportFile}");
        }

        // Only when something was actually freed (or something failed to be, per the gate
        // above). A user whose disk usage drops should be able to point at the line that says why, so
        // this is not gated on verbosity.
        if (retentionOutcome is { } sweep)
        {
            // `sweptCount` is runs SELECTED for deletion, not runs actually deleted --
            // RunSweeper.Sweep subtracts bytes back out on a failed delete but the decision itself still
            // counts as "selected". Without the failure suffix, a permission-denied sweep would print
            // "cleaned 3 staging database(s) ... freed 0 B" and say nothing about the 3 failures. The
            // full failure list stays out of pz run's output on purpose -- pz clean prints those on
            // demand; here only the count is surfaced.
            var failureSuffix = sweep.Failures.Count > 0
                ? $" ({sweep.Failures.Count} could not be deleted; run pz clean for details)"
                : string.Empty;
            // A remote store has no staging.duckdb to sweep -- what actually got deleted is
            // whole runs (its pz.runs/run_nodes/run_events rows), so the unit said here must match.
            var unit = backends.Artifacts is LocalRunArtifactStore ? "staging database(s)" : "run(s)";
            Summary(
                $"cleaned {sweptCount} {unit} and {sweep.TmpDirsSwept} stale workdir(s) — " +
                $"freed {ByteSizeFormat.Format(sweep.BytesFreed + sweep.TmpBytesFreed)}{failureSuffix}");
        }
        else if (retentionNote is not null)
        {
            Notice(retentionNote);
        }

        // The watermark state write is the LAST state action this run takes -- after the node-results
        // snapshots above and everything else (bus drain, renderer disposal, summary line). fullDag (not
        // the effective/selected subset) is passed so WatermarkAdvancement can walk the real DAG's
        // descendant edges; it filters to result.Nodes (this run's effective set) itself.
        //
        // WatermarkAdvancement's own doc comment states watermark state "must never block or be blocked
        // by" the run_results artifact -- so a persistence failure here (disk full, permission error,
        // unwritable state path) must never flip an otherwise-successful run's outcome to Fatal. Surface
        // it as the same advisory "note: " line the corrupt-file notice above uses, and fall through to
        // the normal status-derived exit code. Cancellation is not swallowed: it must still propagate.
        //
        // Advancement isolates each dataset, so what comes back is every dataset that did not advance;
        // the catch is only for a failure outside any one dataset's write.
        //
        // A read-only run advances nothing: a dataset with no sink downstream would otherwise advance on its
        // source's success alone, and the next real run would skip the rows this one only looked at.
        if (!policy.ReadOnlyState)
        {
            try
            {
                ReportNotAdvanced("watermarks", "watermark",
                    WatermarkAdvancement.Advance(fullDag, result.Nodes, watermarkStore));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var sanitized = MessageRedaction.Redact(ex);
                Notice(
                    $"could not persist watermarks ({sanitized}); the next run will re-extract from the previous watermark");
            }
        }

        void ReportNotAdvanced(string what, string previous, IReadOnlyList<AdvancementFailure> failures)
        {
            if (failures.Count == 0)
            {
                return;
            }

            var datasets = string.Join("; ", failures.Select(f => $"{f.Key} ({f.Reason})"));
            Notice(
                $"could not persist {what} for {failures.Count} dataset(s) after their sinks committed " +
                $"[{PzErrorCode.StateNotAdvanced}]: {datasets}; the next run will re-extract from the previous " +
                $"{previous}, which duplicates rows into append outputs — check the state store, then `pz state show`");
        }

        // Sync-state persistence is a sibling of the watermark advancement immediately above --
        // same "last action, never blocks/is blocked by run_results.json" placement, same non-fatal
        // try/catch discipline (a persistence failure here must never flip an otherwise-successful run's
        // exit code), and the same read-only exemption.
        if (!policy.ReadOnlyState)
        {
            try
            {
                ReportNotAdvanced("sync state", "token",
                    SyncStateAdvancement.Advance(fullDag, result.Nodes, syncStateStore));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var sanitized = MessageRedaction.Redact(ex);
                Notice(
                    $"could not persist sync state ({sanitized}); the next run will re-extract from the previous token");
            }
        }

        // A cdc snapshot that created a slot in this run but whose token no store now holds leaves nothing
        // behind: after advancement, so "did the token persist" has its final answer. A read-only run read
        // every cdc dataset as a plain snapshot, so it never records one.
        if (runCtx.CdcSnapshotTokens.Count > 0)
        {
            await CdcSnapshotCleanup.DropUncommittedAsync(fullDag, runCtx.CdcSnapshotTokens, syncStateStore, registry,
                Notice);
        }

        // THE terminal write, and the last durable action the run takes. Everything a finished run must
        // persist -- node results, plan, retention, watermarks, sync state -- has happened by the time
        // control reaches here, so a run_results.json that says "success" genuinely means the run
        // finished.
        //
        // Unconditional on purpose. The watermark write must be the run's last state action and must
        // "never block or be blocked by" the run_results artifact; that non-blocking property is supplied
        // by the try/catch discipline immediately above (a persist failure prints a note and falls
        // through to the status-derived exit code), NOT by writing run_results first.
        finalize.Dispose();
        snapshotEvents.TryWriteSnapshot(result.Nodes, terminalStatus, eventsDropped, phases.Snapshot(),
            extensions.Loaded);
        runSpan.Finish();

        var exit = result.Status switch
        {
            RunStatus.Success => RunExit.Succeeded,
            RunStatus.CompletedWithFailures => RunExit.NodeFailures,
            RunStatus.Fatal => RunExit.Fatal,
            _ => throw new ArgumentOutOfRangeException(nameof(result), result.Status, "unknown run status"),
        };
        return Completed(new RunOutcome(runId, exit, result.Status, result.Nodes)
        {
            RunWarnings = warnings.Snapshot(),
            Report = report,
        });
    }

    /// <summary>The refusal of a sandbox request that cannot be honoured, or null.</summary>
    private static PzError? SandboxRequestError(RunRequest request)
    {
        if (request.Retry is not null)
        {
            return new PzError(PzErrorCode.SandboxRequestInvalid,
                "a sandbox run cannot be a retry: it never records a run a retry could continue", null, null,
                "run `pz run --sandbox` on its own, or `pz retry` without --sandbox");
        }

        if (request.Slice is { } slice && (slice < 1 || slice > RunPolicy.MaxSandboxSlice))
        {
            return new PzError(PzErrorCode.SandboxRequestInvalid,
                $"sandbox slice {slice} is outside 1..{RunPolicy.MaxSandboxSlice}", null, null,
                $"pass --slice with a row count from 1 to {RunPolicy.MaxSandboxSlice} (default {RunPolicy.DefaultSandboxSlice})");
        }

        return null;
    }

    /// <summary>Best effort and never fatal: the record only feeds a report's schema diff, so a failure to describe
    /// the staged relation or to persist it is a missing baseline, not a failed run.</summary>
    private static async Task RecordSinkSchemasAsync(
        CompiledDag dag, IReadOnlyList<NodeResult> results, IDuckSession duck, SinkSchemaStore store, string runId,
        CancellationToken ct)
    {
        var byId = results.ToDictionary(r => r.Id);
        foreach (var node in dag.Nodes)
        {
            if (node.Definition is not SinkOutputDef def ||
                !byId.TryGetValue(node.Id, out var r) ||
                r is not { Status: NodeStatus.Success, Provenance: not NodeProvenance.CarriedForward })
            {
                continue;
            }

            try
            {
                var columns = await StagedColumns.DescribeAsync(duck, StagingNames.ForSinkInput(def.Output.Input), ct)
                    .ConfigureAwait(false);
                if (columns.Count > 0)
                {
                    store.Set(SinkSchemaStore.Key(def.Sink.Name, def.Output.Name),
                        new SchemaBaseline([.. columns.Select(c => new SchemaColumn(c.Name, c.Type))], "", runId));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // No record: the next sandbox run reports "no baseline" for this output.
            }
        }
    }

    private async Task<ChangeReport> BuildAndWriteReportAsync(
        ChangeReportInputs inputs, RunPaths paths, RunResult result, RunEventBus bus, bool compare, CancellationToken ct)
    {
        var outcome = compare ? await SandboxCompare.RunAsync(inputs, ct).ConfigureAwait(false) : null;
        var report = await ChangeReportBuilder.BuildAsync(inputs, outcome, ct).ConfigureAwait(false);

        File.WriteAllBytes(Path.Combine(paths.RunDir, SandboxRun.ReportFile), ChangeReportWriter.Write(report));
        var relative = $".pz/{RunPaths.SandboxRoot}/{paths.RunId}/{SandboxRun.ReportFile}";
        bus.Publish(new ChangeReportWrittenEvent(TimeProvider.System.GetUtcNow(), paths.RunId, relative,
            report.Effects.HashInputs.Count, result.Nodes.Count(n => n.Status == NodeStatus.Failed)));
        return report;
    }

    private static string StatusName(RunStatus status) => status switch
    {
        RunStatus.Success => "success",
        RunStatus.CompletedWithFailures => "completed_with_failures",
        RunStatus.Fatal => "fatal",
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, "unknown run status"),
    };

    private void Emit(HostMessage message)
    {
        lock (_noticeGate)
        {
            _messages.Add(message);
            onMessage?.Invoke(message);
        }
    }

    private void Notice(string text) => Emit(new HostMessage(HostMessageKind.Notice, text));

    private void Advisory(string text) => Emit(new HostMessage(HostMessageKind.Advisory, text));

    private void Summary(string text) => Emit(new HostMessage(HostMessageKind.Summary, text));

    private HostResult<RunOutcome> Completed(RunOutcome outcome) => Result(outcome, []);

    private HostResult<RunOutcome> Failed(string runId, IReadOnlyList<PzError> errors, bool fatal = false) =>
        Result(new RunOutcome(runId, RunExit.Refused, null, []), errors, fatal);

    private HostResult<RunOutcome> Result(RunOutcome outcome, IReadOnlyList<PzError> errors, bool fatal = false)
    {
        lock (_noticeGate)
        {
            return new HostResult<RunOutcome>(outcome, DiagnosticMapper.From(errors), [.. _messages], fatal);
        }
    }

    /// <summary>The renderer of a run nobody observes: the pump and its drain still run, so the finalisation
    /// sequence is the same either way.</summary>
    private sealed class NullRenderer : IEventRenderer
    {
        public void Render(RunEvent evt)
        {
        }
    }
}
