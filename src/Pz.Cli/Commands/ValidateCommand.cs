using Pz.Cli.Rendering;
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
        command.Options.Add(FixOption);
        command.Options.Add(SharedOptions.Overlay);
        command.SetAction((parseResult, ct) =>
        {
            var projectDir = parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory();
            var json = parseResult.GetValue(SharedOptions.Json);
            var overlay = parseResult.GetValue(SharedOptions.Overlay);
            var connect = parseResult.GetValue(connectOption);
            var fix = parseResult.GetValue(FixOption);
            if (overlay is not null && (connect || fix))
            {
                // --fix computes edits from the buffers and would apply them to the saved files; --connect would
                // open the connections the buffers name. Neither is an analysis of unsaved text.
                return Task.FromResult(SharedInputHelpers.FailLoad(json, [new PzError(PzErrorCode.OverlayRefused,
                    $"--overlay cannot be combined with {(fix ? "--fix" : "--connect")}.", null, null,
                    "save the files and run without --overlay")]));
            }

            return SharedInputHelpers.WithOverlayAsync(overlay, projectDir, json, () => Execute(
                projectDir,
                parseResult.GetValue(varsOption),
                connect,
                parseResult.GetValue(SharedOptions.NoLockCheck),
                ct,
                json,
                parseResult.GetValue(SharedOptions.ShowFixes),
                fix));
        });
        return command;
    }

    /// <summary>`--fix`: apply every safe fix (see <see cref="DiagnosticConsole.SafeFix"/>) before reporting.</summary>
    internal static Option<bool> FixOption { get; } = new("--fix")
    {
        Description = "Apply every fix that needs no choice (one fix, one edit), then validate again and report what is left",
    };

    /// <summary>Fixing one tier's errors can reveal the next tier's, so --fix validates again after each round; a fix
    /// that does not make its error go away stops after this many rounds instead of looping.</summary>
    private const int MaxFixRounds = 5;

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, bool connect, bool noLockCheck, CancellationToken ct, bool json = false,
        bool showFixes = false, bool fix = false)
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

        if (fix && await ApplySafeFixesAsync(projectDir, overrides, json, ct) is { } refused)
        {
            return Fail(json, [refused], showFixes);
        }

        var opened = new PzHost().Open(projectDir, new OpenOptions(overrides, OnMessage: Print));
        if (!opened.Ok)
        {
            return Fail(json, opened.Errors, showFixes);
        }

        await using var session = opened.Value!;
        var result = await session.ValidateAsync(
            // Under --overlay nothing is written, so the schema cache is not either.
            new ValidateOptions(connect, noLockCheck, WriteSchemaCache: !Pz.Core.Loading.ProjectFiles.OverlayActive), ct);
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


    /// <summary>Validates without printing, applies the safe fixes of the errors found, and repeats until a round
    /// finds none. Prints one <c>fixed</c> line per fix (stderr under --json, which keeps stdout for the envelope).
    /// An edit already applied in an earlier round is not applied again: if its error is still there, the fix did
    /// not cure it, and the error is reported like any other. Returns the refusal when a fix could not be written
    /// (nothing of that round was written), else null.</summary>
    private static async Task<Diagnostic?> ApplySafeFixesAsync(
        string projectDir, Dictionary<string, object?>? overrides, bool json, CancellationToken ct)
    {
        var output = json ? Console.Error : Console.Out;
        var done = new HashSet<DiagnosticEdit>();
        for (var round = 0; round < MaxFixRounds; round++)
        {
            var errors = await SilentErrorsAsync(projectDir, overrides, ct);
            var chosen = new List<(Diagnostic Error, DiagnosticEdit Edit)>();
            foreach (var error in errors)
            {
                if (DiagnosticConsole.SafeFix(error) is not { } safe)
                {
                    continue;
                }

                var edit = safe.Edits[0];
                // Two diagnostics can offer the same edit; one that overlaps an edit already chosen waits for the
                // next round, when it is reported again against the edited text.
                if (done.Contains(edit) || chosen.Any(c => c.Edit == edit) || chosen.Any(c => Overlaps(c.Edit, edit)))
                {
                    continue;
                }

                chosen.Add((error, edit));
            }

            if (chosen.Count == 0)
            {
                return null;
            }

            var applied = FixApplier.Apply(projectDir, new DiagnosticFix("pz validate --fix", [.. chosen.Select(c => c.Edit)]));
            if (!applied.Applied)
            {
                return applied.Error!;
            }

            foreach (var (error, edit) in chosen)
            {
                done.Add(edit);
                var at = edit.Range!.Value.Start;
                output.WriteLine($"fixed {edit.File}:{at.Line}:{at.Col}: {error.Fixes[0].Title} ({error.Code})");
            }
        }

        return null;
    }

    private static bool Overlaps(DiagnosticEdit a, DiagnosticEdit b) =>
        a.File == b.File && a.Range is { } x && b.Range is { } y &&
        Before(x.Start, y.End) && Before(y.Start, x.End);

    private static bool Before(DiagnosticPosition a, DiagnosticPosition b) =>
        a.Line < b.Line || (a.Line == b.Line && a.Col < b.Col);

    /// <summary>Tiers 1-4, nothing printed and nothing written: the errors a fix round works from.</summary>
    private static async Task<IReadOnlyList<Diagnostic>> SilentErrorsAsync(
        string projectDir, Dictionary<string, object?>? overrides, CancellationToken ct)
    {
        var opened = new PzHost().Open(projectDir, new OpenOptions(overrides));
        if (!opened.Ok)
        {
            return opened.Errors;
        }

        await using var session = opened.Value!;
        var result = await session.ValidateAsync(
            new ValidateOptions(Connect: false, NoLockCheck: true, WriteSchemaCache: false), ct);
        return result.Errors;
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
