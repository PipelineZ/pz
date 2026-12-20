using Pz.Diagnostics.Rendering;
using Pz.Host;
using System.CommandLine;
using Pz.Cli.Otel;
using Pz.Cli.Rendering;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Execution;
using Pz.Engine.Dispatch;

namespace Pz.Cli.Commands;

internal static class RunCommand
{
    /// <summary>The one diagnostic for <c>--log-sql</c> without <c>--log-format json</c>: the statements can carry values
    /// <c>env()</c> inlined, and only the json stream goes to a consumer that is expected to mask them.</summary>
    internal const string LogSqlNeedsJson =
        $"error {PzErrorCode.UsageInvalid}: --log-sql needs --log-format json: resolved SQL can carry values env() inlined, so it is written only " +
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
        var sandboxOption = new Option<bool>("--sandbox")
        {
            Description = "Run the selected flow(s) without changing anything real: every source read is capped " +
                "at --slice rows, every sink writes to a DuckDB file under .pz/sandbox/ instead of its target, " +
                "state is read-only (cdc is read as a snapshot, no watermark advances), and a change report " +
                "says what a real run would do. The report is information: the exit code follows the nodes " +
                "and checks alone.",
        };
        var sliceOption = new Option<int?>("--slice")
        {
            Description = $"With --sandbox: the most rows each source read lands, 1 to 100000 (default {SandboxDefaultSlice}).",
        };
        var compareOption = new Option<bool>("--compare")
        {
            Description = "With --sandbox: read each real sink's row count (through its own connector, read only) " +
                "and show it next to the sandbox's, as a row-count delta in the change report; its columns are also the baseline of the schema diff.",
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
        command.Options.Add(sandboxOption);
        command.Options.Add(sliceOption);
        command.Options.Add(compareOption);
        command.Options.Add(PolicyArgs.ApprovedPlan);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.All);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.LogFormat);
        SharedOptions.AddOtel(command);
        command.Options.Add(SharedOptions.StateUrl);
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(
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
            parseResult.GetValue(logSqlOption),
            parseResult.GetValue(sandboxOption),
            parseResult.GetValue(sliceOption),
            parseResult.GetValue(compareOption))));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, string[] names, string? select, bool all, bool failFast,
        bool noLockCheck, string? logFormatRaw, OtelRaw? otelRaw, string? stateUrlRaw,
        bool fullRefresh, bool untilCaughtUp, int? maxRuns, CancellationToken ct, bool logSql = false,
        bool sandbox = false, int? slice = null, bool compare = false)
    {
        if (compare && !sandbox)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --compare needs --sandbox");
            return ExitCodes.ConfigError;
        }

        if (slice is not null && !sandbox)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --slice needs --sandbox");
            return ExitCodes.ConfigError;
        }

        if (sandbox && untilCaughtUp)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --sandbox cannot be combined with --until-caught-up: a sandbox never advances a watermark, so it would never catch up");
            return ExitCodes.ConfigError;
        }

        if (maxRuns is not null && !untilCaughtUp)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --max-runs needs --until-caught-up");
            return ExitCodes.ConfigError;
        }

        if (maxRuns < 1)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --max-runs must be at least 1 (got {maxRuns})");
            return ExitCodes.ConfigError;
        }

        if (!TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.UsageInvalid}: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        if (logSql && logFormat != "json")
        {
            Console.Error.WriteLine(LogSqlNeedsJson);
            return ExitCodes.ConfigError;
        }

        if (!TryResolveOtel(otelRaw ?? new(null, null, null, null, null), Environment.GetEnvironmentVariable, out var otel, out var otelError))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {otelError}");
            return ExitCodes.ConfigError;
        }

        if (!untilCaughtUp)
        {
            return await ExecutePass(projectDir, varsJson, names, select, all, failFast, noLockCheck, logFormat, otel,
                stateUrlRaw, fullRefresh, onResults: null, ct, logSql, sandbox, slice, compare);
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

    /// <summary>One `pz run`: open and compile the project, then hand the run to the host, which dry-compiles,
    /// selects and executes. What the host says arrives through <see cref="RunMessageSink"/> as it is raised.</summary>
    private static async Task<int> ExecutePass(
        string projectDir, string? varsJson, string[] names, string? select, bool all, bool failFast,
        bool noLockCheck, string logFormat, TelemetryOptions otel, string? stateUrlRaw, bool fullRefresh,
        Action<IReadOnlyList<NodeResult>>? onResults, CancellationToken ct, bool logSql, bool sandbox = false,
        int? slice = null, bool compare = false)
    {
        Dictionary<string, object?>? overrides;
        try
        {
            overrides = SharedInputHelpers.ParseVars(varsJson);
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return ExitCodes.ConfigError;
        }

        var sink = new RunMessageSink(logFormat, runtimeNotices: null);
        var open = new PzHost().Open(
            projectDir, new OpenOptions(overrides, OnMessage: sink.Handle, StateUrl: stateUrlRaw, RecordPhases: true,
                Environment: PolicyArgs.EnvValue, Actor: PolicyArgs.ActorValue));
        if (open.Usage is { } usage)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {usage}");
            return ExitCodes.ConfigError;
        }

        if (open.Value is not { } opened)
        {
            SharedInputHelpers.WriteErrors(open.Errors);

            return ExitCodes.ConfigError;
        }

        await using var session = opened;
        var compile = session.Compile(new CompileOptions(Anchor: true));
        if (!compile.Ok)
        {
            SharedInputHelpers.WriteErrors(compile.Errors);

            return ExitCodes.ConfigError;
        }

        sink.CompileDone();
        var request = new RunRequest
        {
            Names = names,
            Select = select,
            All = all,
            FailFast = failFast,
            NoLockCheck = noLockCheck,
            FullRefresh = fullRefresh,
            LogSql = logSql,
            Mode = sandbox ? RunMode.Sandbox : RunMode.Run,
            Slice = slice,
            Samples = sandbox,
            ApprovedPlan = PolicyArgs.ApprovedPlanValue,
            Compare = compare,
            Telemetry = otel,
            TraceParent = Environment.GetEnvironmentVariable("TRACEPARENT"),
            TraceState = Environment.GetEnvironmentVariable("TRACESTATE"),
        };
        return await RunSession(session, request, logFormat, otel, sink, rendererFactory: null, onResults, ct);
    }

    /// <summary>The stop-signal and telemetry scope around one <see cref="ProjectSession.RunAsync"/>, and what its
    /// outcome means as an exit code (a test with no check to run says so on stdout and succeeds). Stop signals are owned here, for the whole of the run and not only while
    /// nodes execute. Setup already spawns connector processes, and an unhandled SIGTERM there would kill pz and
    /// orphan them; finalization sits between a sink's commit and the watermark that records it. The first signal
    /// cancels this token -- which after execution nothing listens to, so finalization runs to its end -- and a
    /// second one terminates, so a wedged run is never a trap. The OTel providers are created before the run
    /// starts and disposed (flushed) after it returns, which is after the run summary has been said.</summary>
    internal static async Task<int> RunSession(
        ProjectSession session, RunRequest request, string logFormat, TelemetryOptions otel, RunMessageSink sink,
        Func<IEventRenderer>? rendererFactory, Action<IReadOnlyList<NodeResult>>? onResults, CancellationToken ct)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var stopSignals = StopSignals.Register(stop);
        try
        {
            await using var otelProviders = OtelProviders.Create(otel, sink.RuntimeNote);
            var observer = new RunObserver(
                rendererFactory ?? (() => logFormat == "json" ? new JsonRenderer() : new LiveTreeRenderer()));
            var result = await session.RunAsync(request, observer, stop.Token);
            var outcome = result.Value!;
            if (!result.Ok)
            {
                SharedInputHelpers.WriteErrors(result.Errors);

                return outcome.Exit == RunExit.Fatal || result.IsFatal ? ExitCodes.Fatal : ExitCodes.ConfigError;
            }

            if (outcome.Exit == RunExit.NothingToRun)
            {
                Console.WriteLine(outcome.Note);
                return ExitCodes.Ok;
            }

            onResults?.Invoke(outcome.Nodes);
            if (outcome.Report is { } report)
            {
                WriteReport(report, logFormat);
            }

            return outcome.Exit switch
            {
                RunExit.Succeeded => ExitCodes.Ok,
                RunExit.NodeFailures => ExitCodes.NodeFailures,
                RunExit.Fatal => ExitCodes.Fatal,
                _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome.Exit, "unknown run exit"),
            };
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // Cancelled during setup, before the dispatcher existed to turn it into skipped nodes.
            Console.Error.WriteLine("run cancelled before any node started");
            return ExitCodes.Fatal;
        }
    }

    /// <summary>A sandbox run's change report, after the run summary, as text. In json mode stdout carries only run
    /// events (the stream ends with <c>change_report_written</c>, which names the report file), so nothing is
    /// printed.</summary>
    private static void WriteReport(Pz.Contracts.ChangeReport report, string logFormat)
    {
        if (logFormat == "json")
        {
            return;
        }

        foreach (var line in ChangeReportText.Lines(report))
        {
            Console.Out.WriteLine(line);
        }
    }

    private const int SandboxDefaultSlice = 100;

    /// <summary>The load phase `pz retry` and `pz test` share: opens and compiles (anchored) the project through
    /// the host, printing what the host says through <paramref name="sink"/> and every failure as `pz run` does.
    /// Null means a failure was printed and the caller exits <see cref="ExitCodes.ConfigError"/>; otherwise the
    /// compile has happened and <see cref="RunMessageSink.CompileDone"/> has been said.</summary>
    internal static ProjectSession? OpenAndCompile(
        string projectDir, string? varsJson, string? stateUrlRaw, RunMessageSink sink)
    {
        Dictionary<string, object?>? overrides;
        try
        {
            overrides = SharedInputHelpers.ParseVars(varsJson);
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return null;
        }

        var open = new PzHost().Open(
            projectDir, new OpenOptions(overrides, OnMessage: sink.Handle, StateUrl: stateUrlRaw,
                Environment: PolicyArgs.EnvValue, Actor: PolicyArgs.ActorValue));
        if (open.Usage is { } usage)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {usage}");
            return null;
        }

        if (open.Value is not { } session)
        {
            SharedInputHelpers.WriteErrors(open.Errors);

            return null;
        }

        var compile = session.Compile(new CompileOptions(Anchor: true));
        if (!compile.Ok)
        {
            SharedInputHelpers.WriteErrors(compile.Errors);

            return null;
        }

        sink.CompileDone();
        return session;
    }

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
    internal static bool TryResolveOtel(OtelRaw flags, Func<string, string?> env, out TelemetryOptions options, out string? error)
    {
        options = TelemetryOptions.Off;
        static string? Blank(string? v) => string.IsNullOrWhiteSpace(v) ? null : v.Trim();
        var anyFlag = new[] { flags.Protocol, flags.Endpoint, flags.TracesEndpoint, flags.MetricsEndpoint, flags.HeadersFile }
            .Any(v => !string.IsNullOrWhiteSpace(v));
        string? Pick(string? flag, string variable) => anyFlag ? Blank(flag) : Blank(env(variable));

        var protocolRaw = Pick(flags.Protocol, "PZ_OTEL_PROTOCOL");
        var endpointRaw = Pick(flags.Endpoint, "PZ_OTEL_ENDPOINT");
        var tracesRaw = Pick(flags.TracesEndpoint, "PZ_OTEL_TRACES_ENDPOINT");
        var metricsRaw = Pick(flags.MetricsEndpoint, "PZ_OTEL_METRICS_ENDPOINT");
        var headersFile = Pick(flags.HeadersFile, "PZ_OTEL_HEADERS_FILE") is { } h ? Path.GetFullPath(h) : null;

        TelemetryProtocol protocol;
        switch (protocolRaw)
        {
            case null or "grpc": protocol = TelemetryProtocol.Grpc; break;
            case "http/protobuf": protocol = TelemetryProtocol.HttpProtobuf; break;
            default: error = $"invalid --otel-protocol value '{protocolRaw}' (expected 'grpc' or 'http/protobuf')"; return false;
        }

        if (!TryUrl("--otel-endpoint", endpointRaw, out var endpoint, out error)
            || !TryUrl("--otel-traces-endpoint", tracesRaw, out var traces, out error)
            || !TryUrl("--otel-metrics-endpoint", metricsRaw, out var metrics, out error)) return false;

        if (protocol == TelemetryProtocol.HttpProtobuf && endpoint is not null)
        {
            error = "--otel-endpoint is for grpc; with --otel-protocol http/protobuf set --otel-traces-endpoint and/or --otel-metrics-endpoint";
            return false;
        }
        if (protocol == TelemetryProtocol.Grpc)
        {
            if (traces is not null) { error = "--otel-traces-endpoint needs --otel-protocol http/protobuf"; return false; }
            if (metrics is not null) { error = "--otel-metrics-endpoint needs --otel-protocol http/protobuf"; return false; }
            if (headersFile is not null) { error = "--otel-headers-file needs --otel-protocol http/protobuf"; return false; }
        }

        options = new TelemetryOptions(protocol, endpoint, traces, metrics, headersFile);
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
}
