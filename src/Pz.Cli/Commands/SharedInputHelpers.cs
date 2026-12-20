using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Validation;
using Pz.Cli.Rendering;
using Pz.Host;
using Pz.Mcp;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

/// <summary>Shared by every verb that loads a project (compile, plan, run, test, validate, restore,
/// retry): snapshots the current process's environment variables and parses `--vars`'s raw JSON text,
/// in the exact shapes <c>ProjectLoader.Load</c> expects. Kept in one place, following
/// <see cref="SharedOptions"/>'s precedent, so the command files cannot drift apart.</summary>
internal static class SharedInputHelpers
{
    /// <summary>The project-directory anchor every verb applies before compiling; the rule lives in
    /// <see cref="ProjectSession.AnchorTo"/>.</summary>
    internal static Pz.Core.Model.PzProject AnchorToProjectDir(Pz.Core.Model.PzProject project, string projectDir) =>
        ProjectSession.AnchorTo(project, projectDir);

    /// <summary>Snapshots every environment variable visible to this process into a plain
    /// string-to-string map.</summary>
    internal static Dictionary<string, string> SnapshotEnvironment() => ProjectSession.SnapshotEnvironment();

    /// <summary>The sink for a registry's <see cref="HostMessageKind.Advisory"/> messages (the
    /// <c>--no-lock-check</c> notice, a connector package's own <c>warn</c>): a <c>warning:</c> line on stderr,
    /// printed as it happens and also under <c>--json</c>. Other kinds are the caller's to render.</summary>
    internal static void PrintAdvisory(HostMessage message)
    {
        if (message.Kind == HostMessageKind.Advisory)
        {
            Console.Error.WriteLine($"warning: {message.Text}");
        }
    }

    /// <summary>The sink for the read-only verbs (`pz compile`, `pz ls`) in text mode: each compile notice as a
    /// <c>note:</c> line, the registry's advisories as <c>warning:</c> lines. Warnings are not printed.</summary>
    internal static void PrintNotice(HostMessage message)
    {
        if (message.Kind == HostMessageKind.Notice)
        {
            Console.WriteLine($"note: {message.Text}");
        }
        else
        {
            PrintAdvisory(message);
        }
    }

    /// <summary>Reports a load or compile failure the way the verb's mode says (the <c>ok:false</c> envelope on
    /// stdout under --json, else <c>error</c> lines on stderr) and returns <see cref="ExitCodes.ConfigError"/>.</summary>
    internal static int FailLoad(bool json, IEnumerable<PzError> errors, bool showFixes = false) =>
        FailLoad(json, DiagnosticMapper.From(errors), showFixes);

    internal static int FailLoad(bool json, IEnumerable<Diagnostic> errors, bool showFixes = false)
    {
        if (json)
        {
            WriteJson(CliJson.Errors([.. errors]));
        }
        else
        {
            WriteErrors(errors, showFixes);
        }

        return ExitCodes.ConfigError;
    }

    /// <summary>Parses `--vars`'s raw JSON text into the override map <c>ProjectLoader.Load</c>
    /// consumes. A non-object root (<c>--vars '[1,2]'</c>) and non-JSON text (<c>--vars 'not json'</c>)
    /// both surface as one <see cref="PzValidationException"/> (PZ0102) — that is the only exception type
    /// every calling command's `catch` clause handles, so any other shape would crash the process instead
    /// of exiting cleanly as a config error.</summary>
    internal static Dictionary<string, object?>? ParseVars(string? json) => VarOverrides.Parse(json);

    /// <summary>Prints every non-blocking <see cref="PzWarning"/> from a successful
    /// <c>DagCompiler.Compile</c> to stderr, rendered by <see cref="DiagnosticConsole"/> (compiler style for a
    /// person, the one line <c>warning: CODE message (file), hint: ...</c> in machine mode). Shared by
    /// `pz run`, `pz plan`, and `pz validate`; each calls this immediately after a successful compile,
    /// before proceeding. Never touches the exit code: warnings advise, they don't block.</summary>
    internal static void WriteWarnings(IReadOnlyList<PzWarning> warnings)
    {
        foreach (var w in warnings)
        {
            Console.Error.WriteLine(DiagnosticConsole.Warning(DiagnosticMapper.From(w)));
        }
    }

    /// <summary>The `project.yml is missing` refusal shared by the verbs that read only the <c>state:</c>
    /// key (`pz state`, `pz runs`, `pz clean`): they must not be pointable at a stray `.pz`.</summary>
    internal static bool ProjectYmlExists(string verb, string projectDir, bool json = false)
    {
        if (File.Exists(Path.Combine(projectDir, "project.yml")))
        {
            return true;
        }

        if (json)
        {
            WriteJson(CliJson.Errors([new PzError(
                PzErrorCode.YamlShape, "project.yml is missing", Path.Combine(projectDir, "project.yml"), null,
                $"run pz {verb} from a project directory or pass --project <dir>")]));
            return false;
        }

        Console.Error.WriteLine(
            $"error {PzErrorCode.YamlShape}: project.yml is missing, hint: run pz {verb} from a project directory " +
            "or pass --project <dir>");
        return false;
    }

    /// <summary>Resolves the state backends from project.yml's <c>state:</c> key alone
    /// (<see cref="ProjectLoader.LoadStateOnly"/>), so a broken pipeline or connections file never stops
    /// a state-only verb. Prints the error and returns <c>false</c> when resolution fails.</summary>
    internal static bool TryResolveStateBackends(
        string projectDir, TimeProvider time, out StateBackends backends, bool json = false)
    {
        backends = null!;
        try
        {
            var (name, state, connections) = ProjectLoader.LoadStateOnly(projectDir, SnapshotEnvironment());
            backends = StateBackendFactory.Create(state, name, connections, projectDir, time);
            return true;
        }
        catch (PzValidationException ex)
        {
            if (json) { WriteJson(CliJson.Errors(ex.Errors)); } else { WriteErrors(ex.Errors); }
        }
        catch (PzConfigException ex)
        {
            if (json) { WriteJson(CliJson.Errors([ex.Error])); } else { WriteErrors([ex.Error]); }
        }

        return false;
    }

    /// <summary>The one stdout line a `--json` verb writes.</summary>
    internal static void WriteJson(string envelope) => Console.Out.WriteLine(envelope);

    /// <summary>Prints each error to stderr, rendered by <see cref="DiagnosticConsole"/>: the shape every verb uses
    /// for a failed load, compile or validation.</summary>
    internal static void WriteErrors(IEnumerable<PzError> errors) => WriteErrors(DiagnosticMapper.From(errors));

    /// <param name="showFixes">Opt-in (<c>--show-fixes</c>): every fix of each error. Without it a person sees the
    /// first fix only.</param>
    internal static void WriteErrors(IEnumerable<Diagnostic> errors, bool showFixes = false)
    {
        foreach (var error in errors)
        {
            Console.Error.WriteLine(DiagnosticConsole.Error(error, showFixes));
        }
    }
}
