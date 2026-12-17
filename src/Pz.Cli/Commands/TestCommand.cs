using Pz.Host;
using System.CommandLine;
using Pz.Core.Dag;
using Pz.Core.Validation;

namespace Pz.Cli.Commands;

/// <summary>`pz test`: runs ONLY Check nodes plus whatever ancestors they need (their owning
/// pipeline and, transitively, its sources) — never sinks, since a check node has no descendants
/// and <see cref="RunCommand.ExecuteRun"/>'s selection expansion only pulls in ancestors, never
/// descendants. Reuses the exact same load/compile/dry-compile/run machinery `pz run` does via the
/// shared <see cref="RunCommand.ExecuteRun"/> overload, just with an explicit node-id selection
/// instead of one resolved from a `--select` expression, and read-only: it records only its own run (no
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
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(SharedOptions.Select),
            parseResult.GetValue(SharedOptions.NoLockCheck),
            parseResult.GetValue(SharedOptions.LogFormat),
            SharedOptions.ReadOtel(parseResult),
            parseResult.GetValue(SharedOptions.StateUrl),
            ct));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, string? select, bool noLockCheck, string? logFormatRaw,
        RunCommand.OtelRaw? otelRaw, string? stateUrlRaw, CancellationToken ct)
    {
        if (!RunCommand.TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine(
                $"error: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        if (!RunCommand.TryResolveOtel(otelRaw ?? new(null, null, null, null, null), Environment.GetEnvironmentVariable, out var otel, out var otelError))
        {
            Console.Error.WriteLine($"error: {otelError}");
            return ExitCodes.ConfigError;
        }

        if (!SharedInputHelpers.TryLoadAndCompile(projectDir, varsJson, stateUrlRaw, out var project, out var fullDag))
        {
            return ExitCodes.ConfigError;
        }

        try
        {
            // Same implicit pre-run dry-compile `pz run` does (validation tier 4) -- a broken
            // pipeline is rejected before any real run starts, never as a node failure inside one.
            if (!await SharedInputHelpers.DryCompilePassesAsync(fullDag, project, ct))
            {
                return ExitCodes.ConfigError;
            }

            IReadOnlySet<NodeId>? selectFilter;
            try
            {
                selectFilter = RunSelection.Resolve(fullDag, select);
            }
            catch (PzValidationException ex)
            {
                SharedInputHelpers.WriteErrors(ex.Errors);

                return ExitCodes.ConfigError;
            }

            var checkIds = fullDag.Nodes
                .Where(n => n.Kind == NodeKind.Check)
                .Where(n => selectFilter is null || selectFilter.Contains(n.Id))
                .Select(n => n.Id)
                .ToHashSet();

            if (checkIds.Count == 0)
            {
                Console.WriteLine("no checks defined");
                return ExitCodes.Ok;
            }

            return await RunCommand.ExecuteRun(
                project, fullDag, projectDir, checkIds, failFast: false, noLockCheck, logFormat, ct,
                otel: otel, readOnly: true);
        }
        catch (Exception ex)
        {
            // Mirrors RunCommand.Execute's outer catch: an unexpected exception must never surface
            // as a raw stack trace, and PzValidationException from --select parsing above is already
            // handled locally. The same three diagnosable local I/O shapes get fingerprinted.
            Console.Error.WriteLine($"error {EngineFailureMapper.Map(ex)}");
            return ExitCodes.Fatal;
        }
    }
}
