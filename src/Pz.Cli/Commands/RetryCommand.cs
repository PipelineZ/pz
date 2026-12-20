using Pz.Host;
using System.CommandLine;
using Pz.Core.Validation;

namespace Pz.Cli.Commands;

/// <summary>`pz retry`: re-runs the failed+skipped nodes of the newest run that is not a `pz test` (plus
/// whatever ancestors they need to rebuild ephemeral per-run staging — the same selection-expansion every
/// run does) instead of the whole project. No <c>--select</c>/<c>--vars</c>: a retry re-runs the PRIOR
/// intent verbatim; changing vars means `pz run`. The host plans the retry (<see cref="ProjectSession.PlanRetryAsync"/>)
/// and runs the plan — independent previously-succeeded branches are never re-executed, because they are never
/// part of the selection and selection-expansion only walks ancestors, never descendants/siblings.</summary>
internal static class RetryCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var failFastOption = new Option<bool>("--fail-fast") { Description = "Cancel remaining nodes as soon as one fails" };
        var logSqlOption = SharedOptions.LogSql;
        var fullRefreshOption = new Option<bool>("--full-refresh")
        {
            Description = "Ignore stored watermarks when reading incremental datasets this run -- " +
                "capture and watermark advancement still run, re-establishing them from the full extract.",
        };
        var runOption = new Option<string?>("--run")
        {
            Description = "The run to retry (an id from `pz runs`); default: the newest run that is not a `pz test`",
        };
        var command = new Command("retry",
            "Re-run the failed and skipped nodes (plus required ancestors) of the newest run that is not a " +
            "`pz test`, or of the run --run names, against the current project. No --select/--vars: retry re-runs " +
            "the prior intent verbatim.");
        command.Options.Add(projectOption);
        command.Options.Add(runOption);
        command.Options.Add(failFastOption);
        command.Options.Add(logSqlOption);
        command.Options.Add(fullRefreshOption);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.LogFormat);
        SharedOptions.AddOtel(command);
        command.Options.Add(SharedOptions.StateUrl);
        command.Options.Add(PolicyArgs.ApprovedPlan);
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(failFastOption),
            parseResult.GetValue(SharedOptions.NoLockCheck),
            parseResult.GetValue(SharedOptions.LogFormat),
            SharedOptions.ReadOtel(parseResult),
            parseResult.GetValue(SharedOptions.StateUrl),
            parseResult.GetValue(fullRefreshOption),
            ct,
            parseResult.GetValue(logSqlOption),
            parseResult.GetValue(runOption))));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, bool failFast, bool noLockCheck, string? logFormatRaw, RunCommand.OtelRaw? otelRaw,
        string? stateUrlRaw, bool fullRefresh, CancellationToken ct, bool logSql = false, string? runId = null)
    {
        if (!RunCommand.TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.UsageInvalid}: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        if (logSql && logFormat != "json")
        {
            Console.Error.WriteLine(RunCommand.LogSqlNeedsJson);
            return ExitCodes.ConfigError;
        }

        if (!RunCommand.TryResolveOtel(otelRaw ?? new(null, null, null, null, null), Environment.GetEnvironmentVariable, out var otel, out var otelError))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {otelError}");
            return ExitCodes.ConfigError;
        }

        // Compile warnings are not printed by `pz retry`, as they never were.
        var sink = new RunMessageSink(logFormat, runtimeNotices: null, printCompileWarnings: false);
        await using var session = RunCommand.OpenAndCompile(projectDir, varsJson: null, stateUrlRaw, sink);
        if (session is null)
        {
            return ExitCodes.ConfigError;
        }

        // The dry-compile and the prior-run read happen inside the host, in that order. A refusal is an error here;
        // "nothing to retry" is a successful result.
        var planned = await session.PlanRetryAsync(new RetryOptions(fullRefresh, runId), ct);
        if (!planned.Ok)
        {
            // The three refusals are said in their short form; every other failure (a broken pipeline, an
            // unreachable state backend, an unexpected exception) as any verb says its errors.
            if (planned.Errors is [{ Code: var code } refusal] && RefusalCodes.Contains(code))
            {
                Console.Error.WriteLine($"error {refusal.Code}: {refusal.Message}");
            }
            else
            {
                SharedInputHelpers.WriteErrors(planned.Errors);
            }

            return planned.IsFatal ? ExitCodes.Fatal : ExitCodes.ConfigError;
        }

        var result = planned.Value!;
        foreach (var notice in result.ChangedNodeNotices)
        {
            Console.Error.WriteLine(notice);
        }

        if (result.NothingToRetry is { } msg)
        {
            Console.WriteLine(msg);
            return ExitCodes.Ok;
        }

        var plan = result.Plan!;
        if (plan.Reuse.Count > 0)
        {
            Console.WriteLine(
                $"note: reusing staged data for {plan.Reuse.Count} source load(s) from run {plan.Prior.RunId}");
        }

        if (plan.CarriedForward.Count > 0)
        {
            Console.WriteLine(
                $"note: carrying forward {plan.CarriedForward.Count} committed sink write(s) from run {plan.Prior.RunId}");
        }

        // With a plan set the host answers a state backend's config failure (PZ0125/PZ0518/PZ0519) as a refusal,
        // exit 2, wherever in the run it surfaced -- `pz run` answers the same exception as fatal.
        var request = new RunRequest
        {
            NoLockCheck = noLockCheck,
            FailFast = failFast,
            FullRefresh = fullRefresh,
            LogSql = logSql,
            ApprovedPlan = PolicyArgs.ApprovedPlanValue,
            Telemetry = otel,
            TraceParent = Environment.GetEnvironmentVariable("TRACEPARENT"),
            TraceState = Environment.GetEnvironmentVariable("TRACESTATE"),
            Retry = plan,
        };
        return await RunCommand.RunSession(
            session, request, logFormat, otel, sink, rendererFactory: null, onResults: null, ct);
    }

    /// <summary>The errors <see cref="ProjectSession.PlanRetryAsync"/> raises when the prior run cannot be retried
    /// at all.</summary>
    private static readonly HashSet<string> RefusalCodes =
        [PzErrorCode.NoPriorRun, PzErrorCode.PriorRunIncomplete, PzErrorCode.PriorRunFatal, PzErrorCode.RetryRunSuperseded];
}
