using Pz.Diagnostics.Rendering;
using Pz.Host;
using System.CommandLine;
using System.Diagnostics;
using System.Globalization;
using Pz.Cli;
using Pz.Cli.Otel;
using Pz.Cli.Rendering;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Otel;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Events;
using Pz.Engine.Execution;
using Pz.Engine.Preview;
using Pz.Engine.Planning;
using Pz.Engine.Resilience;
using Pz.Engine.Dispatch;
using Pz.Engine.State;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

internal static class RunCommand
{
    /// <summary>The renderer pump gets this long to drain whatever events are still buffered on the bus
    /// after <see cref="RunEventBus.Complete"/> before the process moves on —
    /// a hung terminal/renderer must never hang `pz run` itself.</summary>
    private static readonly TimeSpan RendererDrainTimeout = TimeSpan.FromSeconds(5);

    /// <summary>The one diagnostic for <c>--log-sql</c> without <c>--log-format json</c>: the statements can carry values
    /// <c>env()</c> inlined, and only the json stream goes to a consumer that is expected to mask them.</summary>
    internal const string LogSqlNeedsJson =
        "error: --log-sql needs --log-format json: resolved SQL can carry values env() inlined, so it is written only " +
        "to the NDJSON stream, for a consumer that masks it";

    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var failFastOption = new Option<bool>("--fail-fast") { Description = "Cancel remaining nodes as soon as one fails" };
        var logSqlOption = SharedOptions.LogSql;
        var fullRefreshOption = new Option<bool>("--full-refresh")
        {
            Description = "Ignore stored watermarks and sync state when reading incremental/sync datasets " +
                "this run -- capture and advancement still run, re-establishing them from the full extract.",
        };
        var untilCaughtUpOption = new Option<bool>("--until-caught-up")
        {
            Description = "Repeat the run while any windowed source with a stop (`until`, or a SQL ceiling) " +
                "is still behind. Each pass is a full run that commits and advances the watermark before the " +
                "next starts; stops when every such source has caught up, when a run fails (with its exit " +
                "code), or at --max-runs.",
        };
        var maxRunsOption = new Option<int?>("--max-runs")
        {
            Description = $"With --until-caught-up: the most passes to run (default {CaughtUpLoop.DefaultMaxRuns}).",
        };
        var namesArgument = new Argument<string[]>("names")
        {
            Description = "Flow name(s): each runs that node plus every ancestor and descendant (the whole flow through it)",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var command = new Command("run",
            "Execute a flow end-to-end: load sources, run pipelines and checks, write sinks. " +
            "`pz run <name>` runs the flow through that node; with 2+ independent flows, bare " +
            "`pz run` is an error (PZ0215) -- name a flow, use --select, or pass --all.");
        command.Arguments.Add(namesArgument);
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(failFastOption);
        command.Options.Add(logSqlOption);
        command.Options.Add(fullRefreshOption);
        command.Options.Add(untilCaughtUpOption);
        command.Options.Add(maxRunsOption);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.All);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.LogFormat);
        SharedOptions.AddOtel(command);
        command.Options.Add(SharedOptions.StateUrl);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(namesArgument) ?? [],
            parseResult.GetValue(SharedOptions.Select),
            parseResult.GetValue(SharedOptions.All),
            parseResult.GetValue(failFastOption),
            parseResult.GetValue(SharedOptions.NoLockCheck),
            parseResult.GetValue(SharedOptions.LogFormat),
            SharedOptions.ReadOtel(parseResult),
            parseResult.GetValue(SharedOptions.StateUrl),
            parseResult.GetValue(fullRefreshOption),
            parseResult.GetValue(untilCaughtUpOption),
            parseResult.GetValue(maxRunsOption),
            ct,
            parseResult.GetValue(logSqlOption)));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, string[] names, string? select, bool all, bool failFast,
        bool noLockCheck, string? logFormatRaw, OtelRaw? otelRaw, string? stateUrlRaw,
        bool fullRefresh, bool untilCaughtUp, int? maxRuns, CancellationToken ct, bool logSql = false)
    {
        if (maxRuns is not null && !untilCaughtUp)
        {
            Console.Error.WriteLine("error: --max-runs needs --until-caught-up");
            return ExitCodes.ConfigError;
        }

        if (maxRuns < 1)
        {
            Console.Error.WriteLine($"error: --max-runs must be at least 1 (got {maxRuns})");
            return ExitCodes.ConfigError;
        }

        if (!TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine(
                $"error: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        if (logSql && logFormat != "json")
        {
            Console.Error.WriteLine(LogSqlNeedsJson);
            return ExitCodes.ConfigError;
        }

        if (!TryResolveOtel(otelRaw ?? new(null, null, null, null, null), Environment.GetEnvironmentVariable, out var otel, out var otelError))
        {
            Console.Error.WriteLine($"error: {otelError}");
            return ExitCodes.ConfigError;
        }

        if (!untilCaughtUp)
        {
            return await ExecutePass(projectDir, varsJson, names, select, all, failFast, noLockCheck, logFormat, otel,
                stateUrlRaw, fullRefresh, onResults: null, ct, logSql);
        }

        // Each pass is a whole run -- load and compile included -- so `until: now` and the stored watermarks
        // are re-read every time. --full-refresh applies to the first pass only: on every later pass it would
        // reload the first window again and never catch up.
        //
        // The loop owns stop signals for its whole lifetime, alongside each pass's own registration: a signal
        // that lands while a pass finalizes leaves that pass's exit code at 0, and one between passes has no
        // run to cancel -- either way, no further pass may start.
        using var loopStop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var loopSignals = StopSignals.Register(loopStop);
        var limit = maxRuns ?? CaughtUpLoop.DefaultMaxRuns;
        for (var pass = 1; ; pass++)
        {
            IReadOnlyList<NodeResult> results = [];
            var exitCode = await ExecutePass(projectDir, varsJson, names, select, all, failFast, noLockCheck,
                logFormat, otel, stateUrlRaw, fullRefresh && pass == 1, onResults: nodes => results = nodes,
                loopStop.Token, logSql);
            var stop = CaughtUpLoop.Decide(exitCode, results, pass, limit);
            if (stop is not CaughtUpStop.RunFailed && loopStop.IsCancellationRequested)
            {
                stop = CaughtUpStop.Cancelled;
                exitCode = ExitCodes.Fatal;
            }

            if (stop is { } reason)
            {
                // Same routing as the run's own notes: json mode keeps stdout NDJSON-only.
                var summaryWriter = logFormat == "json" ? Console.Error : Console.Out;
                summaryWriter.WriteLine($"note: {CaughtUpLoop.Summary(reason, pass, limit)}");
                return exitCode;
            }
        }
    }

    /// <summary>One `pz run`: load, compile, dry-compile, select, then <see cref="ExecuteRun"/>.</summary>
    private static async Task<int> ExecutePass(
        string projectDir, string? varsJson, string[] names, string? select, bool all, bool failFast,
        bool noLockCheck, string logFormat, OtelOptions otel, string? stateUrlRaw, bool fullRefresh,
        Action<IReadOnlyList<NodeResult>>? onResults, CancellationToken ct, bool logSql)
    {
        var phases = new RunPhaseClock(TimeProvider.System);
        PzProject project;
        CompiledDag fullDag;
        var compileNotices = new List<string>();
        try
        {
            Dictionary<string, string> env;
            using (phases.Begin(RunPhaseClock.Load))
            {
                env = SharedInputHelpers.SnapshotEnvironment();
                var overrides = SharedInputHelpers.ParseVars(varsJson);
                project = ProjectLoader.Load(projectDir, env, overrides);
                project = SharedInputHelpers.AnchorToProjectDir(project, projectDir);
                if (!StateUrlOverride.TryApply(project, stateUrlRaw, env, out project, out var stateUrlError))
                {
                    Console.Error.WriteLine($"error: {stateUrlError}");
                    return ExitCodes.ConfigError;
                }
            }

            using (phases.Begin(RunPhaseClock.Compile))
            {
                var renderCtx = new RenderContext(project, Guid.NewGuid().ToString("N"), DateTimeOffset.UtcNow) { Env = env };
                using var sqlAst = new DuckDbSqlAstReader();
                fullDag = DagCompiler.Compile(project, renderCtx, compileNotices, sqlAst);
            }
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return ExitCodes.ConfigError;
        }

        SharedInputHelpers.WriteWarnings(fullDag.Warnings);

        // Render DagCompiler's non-fatal compile notices (currently only "cursor unverified until
        // --connect / first run") the same way every other CLI verb
        // surfaces advisory-not-error findings -- a plain "note: " stdout line, info-level, never an error.
        foreach (var notice in compileNotices)
        {
            Console.WriteLine($"note: {notice}");
        }

        try
        {
            // Tier 4 (implicit pre-run): SQL dry-compile against contract-derived empty
            // tables in a throwaway DuckDB session, run before the real staging session ever opens (so
            // a rejection here creates no `.pz/runs/` directory). Quiet on success -- unlike `pz
            // validate`, `pz run` prints only errors, never the undeclared-dataset/skip notices.
            IReadOnlySet<NodeId>? selection;
            using (phases.Begin(RunPhaseClock.Validate))
            {
                if (!await SharedInputHelpers.DryCompilePassesAsync(fullDag, project, ct))
                {
                    return ExitCodes.ConfigError;
                }

                try
                {
                    selection = RunSelection.Resolve(fullDag, names, select, all, gateBareMultiFlow: true);
                }
                catch (PzValidationException ex)
                {
                    SharedInputHelpers.WriteErrors(ex.Errors);

                    return ExitCodes.ConfigError;
                }
            }

            return await ExecuteRun(
                project, fullDag, projectDir, selection, failFast, noLockCheck, logFormat, ct,
                otel: otel, fullRefresh: fullRefresh, onResults: onResults, phases: phases, logSql: logSql);
        }
        catch (Exception ex)
        {
            // An unexpected exception escaping the execute phase (disk full, permission
            // errors, an orchestrator-level bug that still manages to throw, etc.) must never surface
            // as a raw stack trace to the user. EngineFailureMapper fingerprints the three diagnosable
            // local I/O shapes (PZ0531/PZ0532/PZ0533); anything else stays the generic PZ0500.
            // PzValidationException from --select parsing below is handled locally within ExecuteRun and
            // never reaches here.
            Console.Error.WriteLine($"error {EngineFailureMapper.Map(ex)}");
            return ExitCodes.Fatal;
        }
    }

    /// <summary>Shared by `pz run` (selection resolved from `--select`, or null for everything) and
    /// `pz test` (<see cref="TestCommand"/> passes an explicit set of Check node ids + whatever
    /// ancestors <see cref="RunOrchestrator"/>'s selection expansion pulls in). Checks execute here
    /// like any other node kind — <paramref name="fullDag"/> is run
    /// as-is, with no Check-node filtering. <paramref name="logFormat"/> is always an already-validated
    /// "text" or "json" (see <see cref="TryParseLogFormat"/>). <paramref name="drainTimeout"/> and
    /// <paramref name="rendererFactory"/> are internal test seams (both default to production behavior:
    /// <see cref="RendererDrainTimeout"/> and the real logFormat-selected renderer) — a stuck-renderer
    /// regression test injects a near-zero timeout and a renderer whose <c>Render</c> never returns, so
    /// the test proves the drain race actually bounds wall-clock time instead of waiting out the real
    /// 5-second default. <paramref name="phases"/> carries load/compile/validate timings from callers that ran
    /// those phases (`pz run`); callers that omit it (`pz retry`, `pz test`, `pz mcp`) get a clock created here,
    /// so their load and compile are not timed. <paramref name="readOnly"/> (`pz test` only) makes the run change
    /// nothing outside its own run directory: cdc datasets are read as plain snapshots (no replication slot is
    /// touched), schema baselines are compared but never written, no watermark or sync token advances, no
    /// retention sweep runs, and the run results say <c>"command": "test"</c> so `pz retry` looks past
    /// them.</summary>
    internal static async Task<int> ExecuteRun(
        PzProject project, CompiledDag fullDag, string projectDir, IReadOnlySet<NodeId>? selection, bool failFast,
        bool noLockCheck, string logFormat, CancellationToken ct,
        TimeSpan? drainTimeout = null, Func<IEventRenderer>? rendererFactory = null, OtelOptions? otel = null,
        bool fullRefresh = false, ReuseManifest? reuse = null, IReadOnlyList<NodeResult>? carriedForward = null,
        ICollection<string>? runtimeNotices = null, Action<string>? onRunId = null,
        Action<IReadOnlyList<NodeResult>>? onResults = null, RunPhaseClock? phases = null, bool logSql = false,
        bool readOnly = false)
    {
        // Stop signals are owned here, for the whole of the run and not only while nodes execute. Setup
        // already spawns connector processes, and an unhandled SIGTERM there would kill pz and orphan
        // them; finalization sits between a sink's commit and the watermark that records it. The first
        // signal cancels this token — which after execution nothing listens to, so finalization runs to
        // its end — and a second one terminates, so a wedged run is never a trap.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var stopSignals = StopSignals.Register(stop);
        try
        {
            return await ExecuteRunCore(
                project, fullDag, projectDir, selection, failFast, noLockCheck, logFormat, stop.Token, drainTimeout,
                rendererFactory, otel ?? OtelOptions.Off, fullRefresh, reuse, carriedForward, runtimeNotices, onRunId,
                onResults, phases, logSql, readOnly);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // Cancelled during setup, before the dispatcher existed to turn it into skipped nodes.
            Console.Error.WriteLine("run cancelled before any node started");
            return ExitCodes.Fatal;
        }
    }

    private static async Task<int> ExecuteRunCore(
        PzProject project, CompiledDag fullDag, string projectDir, IReadOnlySet<NodeId>? selection, bool failFast,
        bool noLockCheck, string logFormat, CancellationToken ct,
        TimeSpan? drainTimeout, Func<IEventRenderer>? rendererFactory, OtelOptions otelOptions,
        bool fullRefresh, ReuseManifest? reuse, IReadOnlyList<NodeResult>? carriedForward,
        ICollection<string>? runtimeNotices, Action<string>? onRunId = null,
        Action<IReadOnlyList<NodeResult>>? onResults = null, RunPhaseClock? phases = null, bool logSql = false,
        bool readOnly = false)
    {
        // A read-only run reads every cdc dataset as a plain snapshot, before planning, so no node of it ever
        // reaches a replication slot: opening one to poll would confirm a position, and a first-run snapshot
        // would create or drop one.
        if (readOnly)
        {
            fullDag = ReadOnlyRun.AsSnapshots(fullDag);
        }

        // Sortable, unique-enough-for-a-local-tool run identity. Runtime identity, not
        // compile output — golden/determinism rules do not apply here.
        var runId =
            $"{DateTimeOffset.UtcNow.ToString("yyyyMMddTHHmmssfff", CultureInfo.InvariantCulture)}Z-" +
            $"{Random.Shared.Next(0, 0x10000):x4}";
        // `pz mcp`'s RunAsync/RetryAsync adapters have no other way to learn which run this call
        // actually performed -- the id is generated here, inside the run's own lifetime, and nowhere
        // else. Invoked once, before anything can fail, so a caller that wants it always gets it even
        // if the run itself then fails partway through.
        onRunId?.Invoke(runId);
        // Every metric point this run records carries pz.run.id (Azure Monitor drops resource attributes on metrics).
        using var runMetrics = PzMeters.BeginRun(runId);
        var startedAt = DateTimeOffset.UtcNow;
        var paths = new RunPaths(projectDir, runId);
        Directory.CreateDirectory(paths.RunDir);

        // Hold an exclusive OS lock on this run dir for the run's lifetime, so a concurrent `pz clean`
        // skips it instead of deleting a live staging DB. The OS
        // releases it even on SIGKILL, so a crashed run's directory becomes sweepable with no heuristic.
        // `pz retry` reaches this same seam through ExecuteRun, so both verbs are covered here.
        using var runDirLock = RunDirLock.Acquire(paths.RunDir);

        // Every run-time "note: " line routes through this one seam instead of a bare Console.WriteLine
        // per site, for two reasons. (1) json mode's "every stdout line parses as JSON" contract (spelled
        // out at the summary line below) must hold for every note -- the state-backend note, the
        // corrupt-state notice, and the watermark/sync persist-failure notes included -- so stdout stays
        // machine-parseable exactly when a fault makes one of them fire. (2) `pz mcp` has no console at
        // all (Console.Out is parked onto stderr before the transport starts), so a note written straight
        // to the console is invisible to an agent: ToolEnvelope's `notices` array would carry compile
        // notices only, and a silent full re-extract from corrupt watermark state would envelope as
        // ok:true / status:success / exit_code:0 / notices:[] -- indistinguishable from a clean run.
        // `runtimeNotices` is how McpCommand's RunAsync/RetryAsync adapters collect them onto
        // McpRunOutcome.Notices; it stays null for the CLI verbs, whose console output is unchanged.
        //
        // The lock matters: the RunContext callback below fires from executor threads, so concurrent
        // nodes can raise notices at once. Console itself is thread-safe; an ICollection is not.
        var noticeWriter = logFormat == "json" ? Console.Error : Console.Out;
        var noticeGate = new Lock();
        void Notice(string text)
        {
            lock (noticeGate)
            {
                runtimeNotices?.Add(text);
                noticeWriter.WriteLine($"note: {text}");
            }
        }

        // The ONLY place OTel providers get wired up: a no-op when otelOptions is off (OTel not
        // configured), so PzActivitySource/PzMeters emission in the engine stays the documented
        // zero-cost no-op. Wired this early so the run span below covers every phase, and disposed
        // (flushed) at this method's natural exit, which is AFTER the run summary is printed below and
        // after the connector hosts (declared later, so disposed earlier) have shut down.
        await using var otel = OtelProviders.Create(otelOptions, Notice);

        // Root span for the whole run, from here through finalize. Opened before the connector hosts
        // spawn so every RPC the plan phase issues (handshake, configure, plan) joins this trace rather
        // than starting one of its own; RunOrchestrator parents each node span on it. A caller's
        // TRACEPARENT makes this span a child in the caller's trace (see ResolveTraceParent).
        var traceParent = ResolveTraceParent(
            Environment.GetEnvironmentVariable("TRACEPARENT"), Environment.GetEnvironmentVariable("TRACESTATE"),
            out var traceParentNote);
        phases ??= new RunPhaseClock(TimeProvider.System);
        using var runActivity = StartRunActivity(traceParent, phases.StartedAt);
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
        StateBackends backends;
        try
        {
            backends = StateBackendFactory.Create(project, projectDir, TimeProvider.System, runId, ct);
            // A test never migrates (or creates) the shared schema: that would change it for every other pz
            // reading the store. It refuses a store that is not at this build's version instead.
            if (readOnly)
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
            Console.Error.WriteLine($"error {ex.Error}");
            return ExitCodes.ConfigError;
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
            SharedInputHelpers.WriteErrors(extensions.Errors);

            return ExitCodes.ConfigError;
        }

        await duck.ExecuteAsync("create schema if not exists staging", ct);
        // Before any node runs, so a node that later fails is listed and a preview of it answers
        // "relation missing" rather than "unknown node".
        await PreviewIndex.WriteAsync(duck, fullDag, project.Pipelines, ct);

        var connectorLog = new ConnectorLogRelay(Notice);

        ConnectorRegistry registry;
        ConnectorHosts? host;
        try
        {
            using (phases.Begin(RunPhaseClock.RestoreCheck))
            {
                (registry, host) = await new PzHost().OpenRegistryAsync(
                    project, projectDir,
                    new RegistryOptions(
                        noLockCheck, runId, otelOptions.ToHostTelemetry(runId), connectorLog.Log,
                        SharedInputHelpers.PrintAdvisory), ct);
            }
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return ExitCodes.ConfigError;
        }

        await using var connectorHost = host;

        ExecutionPlan plan;
        try
        {
            using (phases.Begin(RunPhaseClock.Plan))
            {
                plan = await new ExecutionPlanner(registry)
                    .PlanAsync(fullDag, project.Engine.ForceUniversal, ct, project.Engine,
                        RunOrchestrator.EffectiveNodeIds(fullDag, selection));
            }
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return ExitCodes.ForPlanFailure(ex);
        }

        // plan.json describes the last `pz run`/`pz plan`; nothing in a test reads it, so a test leaves it alone.
        if (!readOnly)
        {
            PlanWriter.Write(plan, Path.Combine(projectDir, ".pz", "target"));
        }

        // SnapshotRunEvents keeps its first-class callback position (registered directly, never only a
        // bus subscriber) so the persisted run-artifact snapshot never depends on the bus or a renderer
        // being alive. RunEventPublisher is the second CompositeRunEvents target, mapping the same
        // callbacks onto the bus for whichever renderer --log-format selected. Writes go through
        // backends.Artifacts (Local or SQL).
        var startedAtIso = ArtifactTimestamp.Render(startedAt.UtcDateTime);
        var snapshotEvents = new SnapshotRunEvents(backends.Artifacts, runId, startedAtIso, readOnly ? "test" : null);
        var bus = new RunEventBus();
        var publisher = new RunEventPublisher(bus, runId, TimeProvider.System, phases);
        var events = new CompositeRunEvents(snapshotEvents, publisher);
        connectorLog.Events = events;

        IEventRenderer baseRenderer = rendererFactory is not null
            ? rendererFactory()
            : logFormat == "json" ? new JsonRenderer() : new LiveTreeRenderer();
        // A configured event sink (state.events: true on a remote backend) fans in alongside
        // whatever --log-format selected; state.events: false (the default) leaves the renderer
        // untouched, so run_events persistence is opt-in even when the rest of state is remote.
        IEventRenderer renderer = backends.EventSink is { } eventSink
            ? new CompositeEventRenderer(baseRenderer, eventSink)
            : baseRenderer;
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
        var runCtx = new RunContext(duck, registry, paths, events, plan, batchOptions, watermarkStore, fullRefresh,
            Notice, Breakers: breakers, Reuse: reuse, SyncState: syncStateStore,
            RateLimiters: rateLimiters, SchemaBaselines: readOnly ? backends.Schemas.AsReadOnly() : backends.Schemas,
            OnSourceDrift: project.OnSourceDrift)
        {
            NodeTimeout = project.Engine.NodeTimeout,
            LogSql = logSql,
        };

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
        if (!readOnly && project.Retention is { } retention)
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
                // Deferred to summaryWriter (not printed here) for the same reason the success line is:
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

        // The bus's writer completes only after RunCompleted has been published, so every
        // event the renderer needs is already enqueued by the time we ask it to drain. A hung renderer
        // must never hang the process -- past the timeout we drop whatever is left with one stderr note.
        bus.Complete();
        var effectiveDrainTimeout = drainTimeout ?? RendererDrainTimeout;
        var drainWon = await Task.WhenAny(pump.Completion, Task.Delay(effectiveDrainTimeout)) == pump.Completion;
        if (!drainWon)
        {
            Console.Error.WriteLine(
                $"warning: renderer did not finish draining run events within {effectiveDrainTimeout.TotalSeconds:0.##}s; remaining output dropped");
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
        if (backends.EventSink is SqlEventRenderer sqlEventRenderer)
        {
            eventsDropped = sqlEventRenderer.Dropped;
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
        // json mode's contract is "every stdout line parses as JSON" (the run_completed NDJSON event
        // already carries this same summary) -- the human-readable line still gets printed, just to
        // stderr instead of stdout, so it stays available without breaking machine parsing of stdout.
        // text mode prints the summary line to stdout.
        // Same writer the run-time notices use (hoisted to the top of this method) -- one rule, one place.
        var summaryWriter = noticeWriter;
        // paths.RunResultsPath names a file that is never written when backends.Artifacts is the SQL
        // store (state.artifacts: true on a remote backend) -- printing it unconditionally would point at
        // a file that does not exist. The local path is exactly right whenever LocalRunArtifactStore is
        // actually in use, including a remote backend with state.artifacts: false.
        var resultsLocation = backends.Artifacts is LocalRunArtifactStore
            ? paths.RunResultsPath
            : $"{project.State.Schema}.runs";
        summaryWriter.WriteLine(
            $"run {runId}: {succeeded} succeeded, {failed} failed, {skipped} skipped ({resultsLocation})");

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
            summaryWriter.WriteLine(
                $"cleaned {sweptCount} {unit} and {sweep.TmpDirsSwept} stale workdir(s) — " +
                $"freed {CleanCommand.FormatBytes(sweep.BytesFreed + sweep.TmpBytesFreed)}{failureSuffix}");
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
        if (!readOnly)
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
        if (!readOnly)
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
        onResults?.Invoke(result.Nodes);

        return result.Status switch
        {
            RunStatus.Success => ExitCodes.Ok,
            RunStatus.CompletedWithFailures => ExitCodes.NodeFailures,
            RunStatus.Fatal => ExitCodes.Fatal,
            _ => throw new ArgumentOutOfRangeException(nameof(result), result.Status, "unknown run status"),
        };
    }

    private static string StatusName(RunStatus status) => status switch
    {
        RunStatus.Success => "success",
        RunStatus.CompletedWithFailures => "completed_with_failures",
        RunStatus.Fatal => "fatal",
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, "unknown run status"),
    };

    /// <summary>Shared by `pz run` and `pz test` (<see cref="TestCommand"/>): <c>--log-format</c>
    /// defaults to "text" when unset and is otherwise restricted to "text"/"json" (case-insensitive) --
    /// an unrecognized value is a CLI usage error, not a crash.</summary>
    internal static bool TryParseLogFormat(string? raw, out string logFormat)
    {
        logFormat = raw ?? "text";
        if (string.Equals(logFormat, "text", StringComparison.OrdinalIgnoreCase))
        {
            logFormat = "text";
            return true;
        }

        if (string.Equals(logFormat, "json", StringComparison.OrdinalIgnoreCase))
        {
            logFormat = "json";
            return true;
        }

        return false;
    }

    internal sealed record OtelRaw(string? Protocol, string? Endpoint, string? TracesEndpoint, string? MetricsEndpoint, string? HeadersFile);

    /// <summary>Shared by `pz run`/`pz test`/`pz retry`. The flags win as a set: when any --otel-* flag is given, every
    /// PZ_OTEL_* variable is ignored, so a stray variable on the host can never turn an explicit, consistent flag set
    /// into a usage error; with no flag, the variables are read instead. Ambient OTEL_EXPORTER_OTLP_* protocol/endpoint
    /// variables are never read (every exporter option is set in code). Mixed settings are usage errors, never
    /// silently ignored. A relative headers file is made absolute, since connectors run in their own directories.</summary>
    internal static bool TryResolveOtel(OtelRaw flags, Func<string, string?> env, out OtelOptions options, out string? error)
    {
        options = OtelOptions.Off;
        static string? Blank(string? v) => string.IsNullOrWhiteSpace(v) ? null : v.Trim();
        var anyFlag = new[] { flags.Protocol, flags.Endpoint, flags.TracesEndpoint, flags.MetricsEndpoint, flags.HeadersFile }
            .Any(v => !string.IsNullOrWhiteSpace(v));
        string? Pick(string? flag, string variable) => anyFlag ? Blank(flag) : Blank(env(variable));

        var protocolRaw = Pick(flags.Protocol, "PZ_OTEL_PROTOCOL");
        var endpointRaw = Pick(flags.Endpoint, "PZ_OTEL_ENDPOINT");
        var tracesRaw = Pick(flags.TracesEndpoint, "PZ_OTEL_TRACES_ENDPOINT");
        var metricsRaw = Pick(flags.MetricsEndpoint, "PZ_OTEL_METRICS_ENDPOINT");
        var headersFile = Pick(flags.HeadersFile, "PZ_OTEL_HEADERS_FILE") is { } h ? Path.GetFullPath(h) : null;

        OtelProtocol protocol;
        switch (protocolRaw)
        {
            case null or "grpc": protocol = OtelProtocol.Grpc; break;
            case "http/protobuf": protocol = OtelProtocol.HttpProtobuf; break;
            default: error = $"invalid --otel-protocol value '{protocolRaw}' (expected 'grpc' or 'http/protobuf')"; return false;
        }

        if (!TryUrl("--otel-endpoint", endpointRaw, out var endpoint, out error)
            || !TryUrl("--otel-traces-endpoint", tracesRaw, out var traces, out error)
            || !TryUrl("--otel-metrics-endpoint", metricsRaw, out var metrics, out error)) return false;

        if (protocol == OtelProtocol.HttpProtobuf && endpoint is not null)
        {
            error = "--otel-endpoint is for grpc; with --otel-protocol http/protobuf set --otel-traces-endpoint and/or --otel-metrics-endpoint";
            return false;
        }
        if (protocol == OtelProtocol.Grpc)
        {
            if (traces is not null) { error = "--otel-traces-endpoint needs --otel-protocol http/protobuf"; return false; }
            if (metrics is not null) { error = "--otel-metrics-endpoint needs --otel-protocol http/protobuf"; return false; }
            if (headersFile is not null) { error = "--otel-headers-file needs --otel-protocol http/protobuf"; return false; }
        }

        options = new OtelOptions(protocol, endpoint, traces, metrics, headersFile);
        error = null;
        return true;
    }

    private static bool TryUrl(string flag, string? raw, out Uri? uri, out string? error)
    {
        uri = null;
        error = null;
        if (raw is null) return true;
        if (Uri.TryCreate(raw, UriKind.Absolute, out var parsed) && (parsed.Scheme == Uri.UriSchemeHttp || parsed.Scheme == Uri.UriSchemeHttps))
        {
            uri = parsed;
            return true;
        }
        error = $"invalid {flag} value '{raw}' (expected an absolute http(s) URL)";
        return false;
    }

    /// <summary>The caller's trace context from <c>TRACEPARENT</c> / <c>TRACESTATE</c> (the OpenTelemetry
    /// environment-carrier convention), so a run started by an orchestrator joins that orchestrator's trace
    /// instead of opening one of its own. The caller's sampling decision is honored: an unsampled parent (flags
    /// <c>00</c>) means pz exports no spans for the run, metrics still flow. Null when unset. An unparseable value comes back through
    /// <paramref name="invalidNote"/> and is ignored: a malformed header must never fail a run.</summary>
    internal static ActivityContext? ResolveTraceParent(string? traceparent, string? tracestate, out string? invalidNote)
    {
        invalidNote = null;
        if (string.IsNullOrWhiteSpace(traceparent)) return null;
        var state = string.IsNullOrWhiteSpace(tracestate) ? null : tracestate.Trim();
        if (ActivityContext.TryParse(traceparent.Trim(), state, isRemote: true, out var context))
            return context;
        invalidNote = $"ignoring TRACEPARENT '{traceparent}': not a W3C traceparent, so this run starts its own trace";
        return null;
    }

    /// <summary>The run's root span, parented on the caller's context when there is one. A no-op null when no
    /// listener is registered (OTel not configured), like every other span in the engine. Back-dated to the run's
    /// first phase when a start time is given.</summary>
    internal static Activity? StartRunActivity(ActivityContext? parent, DateTimeOffset startTime = default) =>
        parent is { } context
            ? PzActivitySource.Instance.StartActivity("run", ActivityKind.Internal, context, startTime: startTime)
            : PzActivitySource.Instance.StartActivity("run", ActivityKind.Internal, default(ActivityContext),
                startTime: startTime);

}
