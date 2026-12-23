using System.Text.Json;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;
using Pz.Engine.Artifacts;
using Pz.Host;

namespace Pz.Mcp.Handlers;

/// <summary>pz_run / pz_retry / pz_run_results — the gated execution tools. Registered ONLY under
/// <c>--allow-run</c> (<see cref="PzMcpServer"/>): unlike
/// every other handler in this project, these move real data and advance watermarks/sync state.
///
/// The heavy lifting -- load+compile, selection resolution, retry planning and the run itself -- is
/// <see cref="ProjectSession"/>'s (<see cref="ProjectSession.RunAsync"/>/<see cref="ProjectSession.PlanRetryAsync"/>,
/// reached through <see cref="PzHost"/>); this class opens the session, refuses a project another live
/// run holds (PZ0604), and turns the host's outcome into the standard envelope, reading the resulting run's
/// node-level detail from <see cref="PzHost.OpenReadyState"/>'s <see cref="StateReaders.Artifacts"/>
/// exactly the way `pz retry`/`pz state show` already do. A run is always `--log-format json` (an MCP caller has
/// no console to render a live tree into), never fail-fast and never skips the lock check: an agent-driven run
/// behaves like a plain `pz run`, never like a CI-tuned one. Neither <c>--otel-*</c> nor <c>--state-url</c> is
/// part of the tool surface.
///
/// stdout belongs to the protocol, so what a run would say on a console goes to stderr: its NDJSON events, its
/// notes, its summary lines and its advisories (<see cref="RunStderr"/>).
///
/// Result payload for pz_run/pz_retry on success: <c>{run_id, status, nodes:[{id,name,status,kind,rows}],
/// exit_code, notices:[…], warnings:[…], note?}</c>. <c>nodes[].rows</c> comes straight off
/// <see cref="PriorNode.Rows"/> -- <see cref="PriorNode"/> carries no duration field (and
/// <see cref="PriorRun"/> itself has no StartedAt), so no <c>duration_ms</c> is
/// emitted; a future run-artifact schema change could add one without breaking this append-only shape.
/// <c>notices</c>/<c>warnings</c> are the DagCompiler compile notices and
/// <see cref="Pz.Core.Dag.CompiledDag.Warnings"/> `pz_compile` already envelopes (identical field shapes
/// to <c>VerifyTools.CompileAsync</c>'s result), then the run's own notes and
/// <see cref="RunOutcome.RunWarnings"/> -- `pz run`/`pz retry` print all of them to the console; MCP has no
/// console, so they ride the result instead of being silently dropped. Both are empty arrays (never omitted) when
/// the run never reached a successful compile. <c>note</c> only appears for `pz_retry`'s "nothing to retry"
/// outcome (<see cref="McpRunOutcome.Note"/>) or for `pz_run_results`'s explicit-id fallback on a remote
/// state backend (see <see cref="RunResults"/>).
///
/// A non-empty <see cref="McpRunOutcome.Errors"/> (config/selection/lock failure -- the run never
/// started) envelopes as <c>ok:false</c>. Everything else -- including a run that DID start but ended
/// "completed_with_failures"/"fatal", or a retry that had nothing to do -- is <c>ok:true</c>: the tool
/// call itself succeeded, and the result payload's own <c>status</c>/<c>exit_code</c> report what
/// actually happened, mirroring how `pz run`'s own exit code (0/1/3) is orthogonal to whether the CLI
/// invocation itself was well-formed.</summary>
internal static class ExecutionTools
{
    // pz's process exit codes (Pz.Cli's ExitCodes, which this assembly cannot reference): what `pz run` would exit
    // with, reported as the envelope's exit_code.
    private const int ExitOk = 0;
    private const int ExitNodeFailures = 1;
    private const int ExitConfigError = 2;
    private const int ExitFatal = 3;

    /// <summary>The outcome of one pz_run/pz_retry call. <see cref="Note"/> carries a successful outcome that is not a
    /// fresh run: <c>pz_retry</c>'s "nothing to retry" has ExitCode Ok and no errors, and the result envelope must
    /// say so explicitly rather than silently re-describing whatever run <see cref="StateReaders.Artifacts"/>'s
    /// <c>ReadLatest()</c> happens to hold. <see cref="RunId"/> is the id of the run actually performed: re-reading
    /// <c>ReadLatest()</c> afterwards would report a DIFFERENT run whenever another run's artifacts sort newer by
    /// the time the envelope is built. Null where no run executed, in which case the envelope falls back to
    /// <c>ReadLatest()</c>.</summary>
    internal sealed record McpRunOutcome(
        int ExitCode,
        IReadOnlyList<PzError> Errors,
        string? Note = null,
        IReadOnlyList<string>? Notices = null,
        IReadOnlyList<PzWarning>? Warnings = null,
        string? RunId = null)
    {
        /// <summary>Set for a sandbox run, whose directory is not under <c>.pz/runs</c>: the envelope is built from
        /// this instead of the run store.</summary>
        public RunOutcome? Sandbox { get; init; }
    }

    /// <summary>What a run says on a console, on stderr: the same lines `pz run --log-format json` writes (notes and
    /// summary lines to stderr, <c>warning:</c> advisories) after the compile. Compile-time messages are the
    /// envelope's, not stderr's. Messages arrive from executor threads, so every write is serialized.</summary>
    private sealed class RunStderr
    {
        private readonly Lock _gate = new();
        private bool _compiled;

        public void CompileDone() => _compiled = true;

        public void Handle(HostMessage message)
        {
            lock (_gate)
            {
                switch (message.Kind)
                {
                    case HostMessageKind.Notice when _compiled:
                        Console.Error.WriteLine($"note: {message.Text}");
                        break;
                    case HostMessageKind.Advisory:
                        Console.Error.WriteLine($"warning: {message.Text}");
                        break;
                    case HostMessageKind.Summary:
                        Console.Error.WriteLine(message.Text);
                        break;
                }
            }
        }
    }

    internal static async Task<string> RunAsync(
        string projectDir, string[] flowNames, bool all, bool fullRefresh, PzHost pz, CancellationToken ct,
        string? select = null, string? varsJson = null, bool sandbox = false, int? slice = null, bool compare = false,
        bool allowRun = true, bool allowData = false, string? approvedPlan = null,
        IProgress<ModelContextProtocol.ProgressNotificationValue>? progress = null)
    {
        // The tool is registered under --allow-run or --allow-data. A sandbox changes nothing real, so either
        // flag lets it run; a real run still needs --allow-run, and what a sandbox reads from the real sinks or
        // returns as rows needs --allow-data.
        if (!sandbox && !allowRun)
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.SandboxRequestInvalid,
                "a real run needs a server started with --allow-run; this server allows sandbox runs only", null, null,
                "call pz_run with sandbox: true")]);
        }

        if (!sandbox && (slice is not null || compare))
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.SandboxRequestInvalid,
                "slice and compare apply to a sandbox run", null, null, "pass sandbox: true")]);
        }

        if (compare && !allowData)
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.SandboxRequestInvalid,
                "compare reads the real sinks, which needs a server started with --allow-data", null, null,
                "run the sandbox without compare, or ask the operator to start the server with --allow-data")]);
        }

        var stderr = new RunStderr();
        ProjectSession session;
        try
        {
            // The path-escape guard (see PathGuard) runs on the project as the user wrote it, before anything
            // executes.
            session = ProjectPhases.Open(pz, projectDir, varsJson, stderr.Handle);
            ProjectPhases.Compile(session, anchor: false);
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }

        // An agent-driven caller has no interactive operator to arbitrate a lock conflict, so refusing outright
        // (rather than blocking on the OS lock inside the run) is the only sane behavior.
        // A sandbox has its own run root and never contends with a real run.
        if (!sandbox && PzHost.FindLiveRunDir(projectDir) is { } heldDir)
        {
            return ToolEnvelope.Errors([LockHeldError(heldDir)]);
        }

        var compile = session.Compile(new CompileOptions(Anchor: true));
        if (compile.Value is not { } compiled)
        {
            return ToolEnvelope.Errors(compile.Errors);
        }

        stderr.CompileDone();
        var request = new RunRequest
        {
            Actor = Pz.Engine.Preview.ActorKind.Ai,
            Mode = sandbox ? RunMode.Sandbox : RunMode.Run,
            Slice = slice,
            Compare = compare,
            Samples = sandbox && allowData,
            Names = flowNames,
            Select = select,
            All = all,
            FullRefresh = fullRefresh,
            ApprovedPlan = approvedPlan,
            TraceParent = Environment.GetEnvironmentVariable("TRACEPARENT"),
            TraceState = Environment.GetEnvironmentVariable("TRACESTATE"),
        };
        var outcome = await ExecuteAsync(
            session, request, [.. compile.Notices], compiled.Dag.Warnings, ct, progress).ConfigureAwait(false);
        return Render(outcome, projectDir, pz);
    }

    internal static async Task<string> RetryAsync(
        string projectDir, bool fullRefresh, PzHost pz, CancellationToken ct, string? approvedPlan = null,
        IProgress<ModelContextProtocol.ProgressNotificationValue>? progress = null, string? runId = null)
    {
        var stderr = new RunStderr();
        ProjectSession session;
        try
        {
            // Same pre-run guard as RunAsync above.
            session = ProjectPhases.Open(pz, projectDir, onMessage: stderr.Handle);
            ProjectPhases.Compile(session, anchor: false);
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }

        if (PzHost.FindLiveRunDir(projectDir) is { } heldDir)
        {
            return ToolEnvelope.Errors([LockHeldError(heldDir)]);
        }

        var compile = session.Compile(new CompileOptions(Anchor: true));
        if (compile.Value is not { } compiled)
        {
            return ToolEnvelope.Errors(compile.Errors);
        }

        stderr.CompileDone();
        var planned = await session.PlanRetryAsync(new RetryOptions(fullRefresh, runId), ct).ConfigureAwait(false);
        if (planned.Value is not { } plan || !planned.Ok)
        {
            return ToolEnvelope.Errors(planned.Errors);
        }

        // The "<node> changed since the failed run" notices `pz retry` prints must ride the envelope too, on BOTH
        // outcomes -- they are the whole explanation for a "nothing to retry (project changed)" result. Order
        // matches the CLI: compile notices first (they were produced first), then the per-stale-node notes, then
        // whatever the run raised.
        List<string> notices = [.. compile.Notices, .. plan.ChangedNodeNotices];
        if (plan.NothingToRetry is { } note)
        {
            return Render(
                new McpRunOutcome(ExitOk, [], note, notices, compiled.Dag.Warnings), projectDir, pz);
        }

        var request = new RunRequest
        {
            Actor = Pz.Engine.Preview.ActorKind.Ai,
            FullRefresh = fullRefresh,
            ApprovedPlan = approvedPlan,
            Retry = plan.Plan,
            TraceParent = Environment.GetEnvironmentVariable("TRACEPARENT"),
            TraceState = Environment.GetEnvironmentVariable("TRACESTATE"),
        };
        var outcome = await ExecuteAsync(session, request, notices, compiled.Dag.Warnings, ct, progress).ConfigureAwait(false);
        return Render(outcome, projectDir, pz);
    }

    /// <summary>Runs <paramref name="request"/> with its NDJSON events on stderr, and maps the host's answer: an error
    /// that stopped the run before it began, or an exception that escaped it, is an envelope error; a refusal while
    /// the run was setting up (a run directory exists) says its errors on stderr and reports the exit code it would
    /// have had, the way the CLI verb does.</summary>
    private static async Task<McpRunOutcome> ExecuteAsync(
        ProjectSession session, RunRequest request, IReadOnlyList<string> notices,
        IReadOnlyList<PzWarning> compileWarnings, CancellationToken ct,
        IProgress<ModelContextProtocol.ProgressNotificationValue>? progress = null)
    {
        // JsonRenderer's own default writer is Console.Out, which `pz mcp` parks onto stderr: the same bytes, said
        // on stderr by name.
        var observer = new RunObserver(() => progress is null
            ? new JsonRenderer(Console.Error)
            : new CompositeEventRenderer(new JsonRenderer(Console.Error), new RunProgressRenderer(progress)));
        var result = await session.RunAsync(request, observer, ct).ConfigureAwait(false);
        var outcome = result.Value!;
        if (!result.Ok && (outcome.Escaped || outcome.Exit != RunExit.Refused || outcome.RunId is null))
        {
            return new McpRunOutcome(outcome.Exit == RunExit.Fatal ? ExitFatal : ExitConfigError, DiagnosticMapper.ToErrors(result.Errors));
        }

        int exitCode;
        if (!result.Ok)
        {
            foreach (var error in result.Errors)
            {
                Console.Error.WriteLine($"error {DiagnosticText.Format(error)}");
            }

            exitCode = result.IsFatal ? ExitFatal : ExitConfigError;
        }
        else
        {
            exitCode = outcome.Exit switch
            {
                RunExit.Succeeded => ExitOk,
                RunExit.NodeFailures => ExitNodeFailures,
                RunExit.Fatal => ExitFatal,
                _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome.Exit, "unknown run exit"),
            };
        }

        return new McpRunOutcome(
            exitCode, [], Notices: [.. notices, .. result.Notices],
            Warnings: [.. compileWarnings, .. outcome.RunWarnings], RunId: outcome.RunId)
        {
            Sandbox = request.Mode == RunMode.Sandbox ? outcome : null,
        };
    }

    private static PzError LockHeldError(string heldDir) => new(PzErrorCode.McpRunLockHeld,
        $"another run is already in progress ('{Path.GetFileName(heldDir)}' holds a live .pz/runs lock)",
        heldDir, null,
        "wait for the other run to finish before retrying -- if no pz process is actually running, the " +
        "lock is stale (the OS releases it on process exit, including a crash) and pz clean can reclaim it");

    /// <summary>pz_run_results(run_id?): the latest run when <paramref name="runId"/> is null/absent --
    /// the common case, and the same read the RunAsync/RetryAsync envelope above already performs. See
    /// <see cref="ReadRun"/> for how an explicit id is resolved on both a local and a remote state
    /// backend.</summary>
    internal static string RunResults(string projectDir, string? runId, PzHost pz)
    {
        try
        {
            var project = ProjectPhases.Load(projectDir);
            var stores = pz.OpenReadyState(project, projectDir);

            var run = ReadRun(stores.Readers, runId);

            if (run is null)
            {
                return ToolEnvelope.Errors([new PzError(PzErrorCode.NoPriorRun,
                    $"no run found for id '{runId ?? "latest"}'", null, null,
                    "call pz_run first, or omit run_id to read the latest run")]);
            }

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                WriteRun(json, run, DataTools.AgentSeesCellValues(pz, projectDir));
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    private static string Render(McpRunOutcome outcome, string projectDir, PzHost pz)
    {
        if (outcome.Errors.Count > 0)
        {
            return ToolEnvelope.Errors(outcome.Errors);
        }

        if (outcome.Sandbox is { } sandbox)
        {
            return RenderSandbox(outcome, sandbox, DataTools.AgentSeesCellValues(pz, projectDir));
        }

        try
        {
            var project = ProjectPhases.Load(projectDir);
            var stores = pz.OpenReadyState(project, projectDir);
            // outcome.RunId is null exactly for pz_retry's "nothing to retry" outcome (no run
            // happened) -- ReadRun's null-id branch then reads whatever is latest. Every other outcome
            // reaching here DID just execute a run, so its own id -- not whatever ReadLatest() happens
            // to return -- is the one this envelope must report.
            var run = ReadRun(stores.Readers, outcome.RunId);

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                if (run is not null)
                {
                    WriteRun(json, run, DataTools.AgentSeesCellValues(pz, projectDir));
                }

                json.WriteNumber("exit_code", outcome.ExitCode);
                EnvelopeJson.WriteStringArray(json, "notices", outcome.Notices ?? []);
                EnvelopeJson.WriteWarnings(json, outcome.Warnings ?? []);
                if (outcome.Note is not null)
                {
                    json.WriteString("note", outcome.Note);
                }

                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    /// <summary>A sandbox run is not in the run store, so its envelope is built from the outcome: the nodes, the
    /// change report (compact, as the report object) and the usual exit code, notices and warnings.</summary>
    private static string RenderSandbox(McpRunOutcome outcome, RunOutcome sandbox, bool cellValues) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            json.WriteString("run_id", sandbox.RunId);
            json.WriteString("status", sandbox.Status switch
            {
                Pz.Engine.Dispatch.RunStatus.Success => "success",
                Pz.Engine.Dispatch.RunStatus.CompletedWithFailures => "completed_with_failures",
                _ => "fatal",
            });
            json.WriteString("command", "sandbox");
            json.WriteStartArray("nodes");
            foreach (var node in sandbox.Nodes)
            {
                json.WriteStartObject();
                json.WriteString("id", node.Id.Value);
                json.WriteString("name", node.Name);
                json.WriteString("status", node.Status.ToString().ToLowerInvariant());
                json.WriteString("kind", node.Kind.ToString());
                json.WriteNumber("rows", node.RowsMoved);
                if (node.Error is { } error)
                {
                    json.WriteStartObject("error");
                    json.WriteString("code", error.Code);
                    json.WriteString("message",
                        AgentMessage(node.Kind.ToString(), error.Message, node.CheckObserved, cellValues));
                    json.WriteEndObject();
                }

                json.WriteEndObject();
            }

            json.WriteEndArray();
            if (sandbox.Report is { } report)
            {
                json.WritePropertyName("change_report");
                json.WriteRawValue(Pz.Contracts.ChangeReportWriter.Write(report, indented: false), skipInputValidation: true);
            }

            json.WriteNumber("exit_code", outcome.ExitCode);
            EnvelopeJson.WriteStringArray(json, "notices", outcome.Notices ?? []);
            EnvelopeJson.WriteWarnings(json, outcome.Warnings ?? []);
            json.WriteEndObject();
        });

    /// <summary>Shared by <see cref="RunResults"/> and <see cref="Render"/>: reads one run by id, or
    /// the latest when <paramref name="runId"/> is null. The store has no keyed read, so an id is found
    /// by walking <see cref="IRunArtifactStore.ReadAllNewestFirst"/> -- lazy on every backend, so the
    /// common case (the id is the newest or nearly so) parses one run, and only a very old id scans
    /// them all. An id no run carries is null, never a different run standing in for it.</summary>
    private static PriorRun? ReadRun(StateReaders stores, string? runId) =>
        runId is null
            ? stores.Artifacts.ReadLatest()
            : stores.Artifacts.ReadAllNewestFirst()
                .FirstOrDefault(r => string.Equals(r.RunId, runId, StringComparison.Ordinal));

    /// <summary>A check's failure message quotes cell values (a sample, a newest value). The agent gets it only when it
    /// may read cell values and the run masked nothing; otherwise the counts the check measured, the pz_profile
    /// counts-only rule. Every other node's message is unchanged.</summary>
    internal static string AgentMessage(string kind, string message, Pz.Contracts.CheckObserved? observed, bool cellValues)
    {
        if (kind != "Check" || (cellValues && observed?.Masked is not true))
        {
            return message;
        }

        const string Why = "the message is withheld from the agent while the project marks or hides columns";
        if (observed is null)
        {
            return $"check failed ({Why})";
        }

        var counts = observed.CountsOnly();
        var value = counts.Value is { } v ? v.ToString(System.Globalization.CultureInfo.InvariantCulture) : "withheld";
        var bound = string.Join(", ", new[]
        {
            counts.Bound.Min is { } min ? $"min {min}" : null,
            counts.Bound.Max is { } max ? $"max {max}" : null,
        }.Where(b => b is not null));
        var rows = counts.Rows is { } r ? $" of {r} rows" : "";
        return $"check failed: {counts.Metric}={value} {counts.Unit}{rows}, bound {bound} ({Why})";
    }

    /// <param name="cellValues">False: a value derived from a cell (a freshness age, a newest value) is left out of the
    /// data facts and only their counts are written.</param>
    private static void WriteRun(Utf8JsonWriter json, PriorRun run, bool cellValues)
    {
        json.WriteString("run_id", run.RunId);
        json.WriteString("status", run.Status);
        // "run" or "test" (a test changed no state); null when the store cannot tell. Additive.
        WriteCommand(json, run);
        json.WriteStartArray("nodes");
        foreach (var node in run.Nodes)
        {
            json.WriteStartObject();
            json.WriteString("id", node.Id);
            json.WriteString("name", node.Name);
            json.WriteString("status", node.Status);
            json.WriteString("kind", node.Kind);
            json.WriteNumber("rows", node.Rows);
            // Additive: omitted for non-failed nodes so existing consumers' bytes are untouched --
            // the append-only envelope discipline.
            if (node.Error is { } error)
            {
                json.WriteStartObject("error");
                json.WriteString("code", error.Code);
                json.WriteString("message", AgentMessage(node.Kind, error.Message, node.CheckObserved, cellValues));
                if (error.Class is { } errorClass)
                {
                    json.WriteString("class", errorClass);
                }

                if (error.Fingerprint is { } fingerprint)
                {
                    json.WriteString("fingerprint", fingerprint);
                }

                json.WriteEndObject();
            }

            // Additive: the data facts, counts only unless the agent may read cell values (and the run masked nothing).
            if (node.CheckObserved is { } observed)
            {
                Pz.Contracts.DataFactsJson.WriteObserved(json,
                    cellValues && observed.Masked is not true ? observed : observed.CountsOnly());
            }

            if (node.DataAsOf is { } dataAsOf)
            {
                Pz.Contracts.DataFactsJson.WriteDataAsOf(json,
                    cellValues && dataAsOf.Masked is not true ? dataAsOf : dataAsOf.CountsOnly());
            }

            json.WriteEndObject();
        }

        json.WriteEndArray();
    }

    /// <summary>The run's command for a caller that must tell a test from a run: "run", "test", or null when the
    /// store recorded none (a SQL Server row from before it kept the command).</summary>
    internal static void WriteCommand(Utf8JsonWriter json, PriorRun run)
    {
        if (run.DisplayCommand is { } command)
        {
            json.WriteString("command", command);
        }
        else
        {
            json.WriteNull("command");
        }
    }
}
