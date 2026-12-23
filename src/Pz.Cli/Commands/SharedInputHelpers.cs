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

    /// <summary>Runs <paramref name="body"/> with the <c>--overlay</c> buffers laid over <paramref name="projectDir"/>
    /// (see <see cref="ProjectOverlay"/>), or as is when there is none. A session opened inside refuses to write. An
    /// unreadable or invalid overlay is reported the way the verb reports a load error.</summary>
    internal static async Task<int> WithOverlayAsync(string? overlayArg, string projectDir, bool json, Func<Task<int>> body)
    {
        if (overlayArg is null)
        {
            return await body().ConfigureAwait(false);
        }

        var parsed = ReadOverlay(overlayArg);
        if (!parsed.Ok)
        {
            return FailLoad(json, parsed.Errors);
        }

        try
        {
            using var scope = parsed.Value!.Enter(projectDir);
            return await body().ConfigureAwait(false);
        }
        catch (PzValidationException ex)
        {
            return FailLoad(json, ex.Errors);
        }
    }

    internal static int WithOverlay(string? overlayArg, string projectDir, bool json, Func<int> body) =>
        WithOverlayAsync(overlayArg, projectDir, json, () => Task.FromResult(body())).GetAwaiter().GetResult();

    /// <summary>The <c>--overlay</c> argument: a file, or <c>-</c> for stdin, read up to four times
    /// <see cref="ProjectOverlay.MaxTotalBytes"/> (JSON escaping included) and parsed.</summary>
    internal static HostResult<ProjectOverlay> ReadOverlay(string arg)
    {
        const long limit = ProjectOverlay.MaxTotalBytes * 4;
        try
        {
            using var stream = arg == "-" ? Console.OpenStandardInput() : File.OpenRead(arg);
            using var bounded = new MemoryStream();
            var buffer = new byte[81920];
            int read;
            while ((read = stream.Read(buffer, 0, buffer.Length)) > 0)
            {
                if (bounded.Length + read > limit)
                {
                    return Refuse($"the overlay is larger than {limit} bytes");
                }

                bounded.Write(buffer, 0, read);
            }

            return ProjectOverlay.Parse(System.Text.Encoding.UTF8.GetString(bounded.GetBuffer(), 0, (int)bounded.Length));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return Refuse($"cannot read the overlay '{arg}': {ex.Message}");
        }

        static HostResult<ProjectOverlay> Refuse(string message) => new(null,
            [DiagnosticMapper.From(new PzError(PzErrorCode.OverlayRefused, message, null, null,
                "pass a JSON file of {\"files\":[{\"path\",\"content\"}]} or - to read it from stdin"))], []);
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
