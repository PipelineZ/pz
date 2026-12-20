using Pz.Core.Validation;
using Pz.Host;
using System.CommandLine;

namespace Pz.Cli.Commands;

/// <summary>`pz test`: runs ONLY Check nodes plus whatever ancestors they need (their owning
/// pipeline and, transitively, its sources) — never sinks, since a check node has no descendants
/// and selection expansion only pulls in ancestors, never descendants. Runs through the same host
/// machinery `pz run` does (<see cref="RunMode.Test"/>), read-only: it records only its own run (no
/// replication slot, schema baseline, watermark, sync token, plan.json, state schema or earlier run is touched).
/// A cdc dataset is read as a full plain snapshot; an incremental or feed dataset reads from its stored position,
/// which does not advance. Known exception: a Kafka source still commits its consumer-group offsets.</summary>
internal static class TestCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var command = new Command("test",
            "Run data checks (not_null, unique, row_count, freshness, accepted_values, custom_sql) " +
            "and their required ancestors (the owning " +
            "pipeline and its sources) without executing any sink. Read-only: it records its own run and " +
            "changes no state. A cdc dataset is read as a full snapshot; an incremental or feed dataset reads " +
            "from its stored position, and nothing advances. Known exception: a Kafka source still commits its " +
            "consumer-group offsets. --select narrows which checks run.");
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.LogFormat);
        SharedOptions.AddOtel(command);
        command.Options.Add(SharedOptions.StateUrl);
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(SharedOptions.Select),
            parseResult.GetValue(SharedOptions.NoLockCheck),
            parseResult.GetValue(SharedOptions.LogFormat),
            SharedOptions.ReadOtel(parseResult),
            parseResult.GetValue(SharedOptions.StateUrl),
            ct)));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, string? select, bool noLockCheck, string? logFormatRaw,
        RunCommand.OtelRaw? otelRaw, string? stateUrlRaw, CancellationToken ct)
    {
        if (!RunCommand.TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.UsageInvalid}: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        if (!RunCommand.TryResolveOtel(otelRaw ?? new(null, null, null, null, null), Environment.GetEnvironmentVariable, out var otel, out var otelError))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {otelError}");
            return ExitCodes.ConfigError;
        }

        // Compile warnings are not printed by `pz test`, as they never were.
        var sink = new RunMessageSink(logFormat, runtimeNotices: null, printCompileWarnings: false);
        await using var session = RunCommand.OpenAndCompile(projectDir, varsJson, stateUrlRaw, sink);
        if (session is null)
        {
            return ExitCodes.ConfigError;
        }

        // The host dry-compiles (a broken pipeline is rejected before any real run starts, never as a node failure
        // inside one), narrows the checks by --select, and says "no checks defined" when none is left.
        var request = new RunRequest
        {
            Mode = RunMode.Test,
            Select = select,
            NoLockCheck = noLockCheck,
            Telemetry = otel,
            TraceParent = Environment.GetEnvironmentVariable("TRACEPARENT"),
            TraceState = Environment.GetEnvironmentVariable("TRACESTATE"),
        };
        return await RunCommand.RunSession(
            session, request, logFormat, otel, sink, rendererFactory: null, onResults: null, ct);
    }
}
