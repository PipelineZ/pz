using Pz.Host;
using System.CommandLine;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.Mcp;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.Validation;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

/// <summary>`pz validate`: tiers 1-2 (load + compile) -> tier 3 (connector config JSON-Schema +
/// cross-field validation) -> tier 4 (SQL dry-compile against contract-derived empty tables) -> tier 5
/// (connectivity probes + schema drift), only with `--connect` and only if tiers 1-4 passed
/// (cheapest-first: a broken project never reaches a network probe). Each tier reports ALL its findings
/// before the next tier runs. Tiers 1-4 (and a plain `pz validate` invocation) write no artifacts (no
/// `.pz/target` mutation); tier 5 is the one exception -- it writes `.pz/target/schemas.json` for every
/// source dataset without a declared `columns:` contract (<see cref="SchemaCacheWriter"/>).
/// The project-directory anchor is applied ONLY to the project instance tier 5 uses to open connectors (so
/// `localfiles` datasets resolve real paths) -- tier 3 always validates connection/dataset config exactly
/// as the user wrote it, pre-injection.</summary>
internal static class ValidateCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var connectOption = new Option<bool>("--connect")
        {
            Description = "Also probe connectivity and detect schema drift (tier 5)",
        };
        var command = new Command("validate",
            "Validate config and SQL without running anything (tiers 1-4: shape, semantics, " +
            "connector option schemas, SQL dry-compile); with --connect, also probe live " +
            "connections and schema drift (tier 5).");
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(connectOption);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.Json);
        command.Options.Add(SharedOptions.ShowFixes);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(connectOption),
            parseResult.GetValue(SharedOptions.NoLockCheck),
            ct,
            parseResult.GetValue(SharedOptions.Json),
            parseResult.GetValue(SharedOptions.ShowFixes)));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, bool connect, bool noLockCheck, CancellationToken ct, bool json = false,
        bool showFixes = false)
    {
        // With --json nothing is printed but the one envelope: notes and warnings ride it, and only the
        // registry's advisories go to stderr as they happen.
        void Print(HostMessage message)
        {
            switch (message.Kind)
            {
                case HostMessageKind.Advisory:
                    SharedInputHelpers.PrintAdvisory(message);
                    break;
                case HostMessageKind.Warning when !json:
                    SharedInputHelpers.WriteWarnings([message.Warning!]);
                    break;
                case HostMessageKind.Notice when !json:
                    Console.WriteLine($"note: {message.Text}");
                    break;
            }
        }

        Dictionary<string, object?>? overrides;
        try
        {
            overrides = SharedInputHelpers.ParseVars(varsJson);
        }
        catch (PzValidationException ex)
        {
            return Fail(json, ex.Errors);
        }

        var opened = new PzHost().Open(projectDir, new OpenOptions(overrides, OnMessage: Print));
        if (!opened.Ok)
        {
            return Fail(json, opened.Errors, showFixes);
        }

        await using var session = opened.Value!;
        var result = await session.ValidateAsync(
            new ValidateOptions(connect, noLockCheck, WriteSchemaCache: true), ct);
        if (!result.Ok)
        {
            return Fail(json, result.Errors, showFixes);
        }

        var report = result.Value!;
        if (json)
        {
            SharedInputHelpers.WriteJson(CliJson.Validate(
                report.Pipelines, report.ConnectionsChecked, report.UndeclaredDatasets,
                [.. result.Notices], result.Warnings));
            return ExitCodes.Ok;
        }

        Console.WriteLine($"validation passed ({report.Pipelines} pipelines, {report.ConnectionsChecked} connections checked)");
        return ExitCodes.Ok;
    }


    /// <summary>Reports a validation failure (all of <paramref name="errors"/>) the way the verb's mode
    /// says: the <c>ok:false</c> envelope on stdout under --json, else <c>error</c> lines on stderr. Exit
    /// code 2 either way.</summary>
    private static int Fail(bool json, IEnumerable<PzError> errors) =>
        Fail(json, DiagnosticMapper.From(errors), false);

    private static int Fail(bool json, IEnumerable<Diagnostic> errors, bool showFixes)
    {
        if (json)
        {
            SharedInputHelpers.WriteJson(CliJson.Errors([.. errors]));
        }
        else
        {
            SharedInputHelpers.WriteErrors(errors, showFixes);
        }

        return ExitCodes.ConfigError;
    }
}
