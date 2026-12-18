using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Handlers;

/// <summary>The load→compile composition every MCP handler that touches a project performs, as a decorator
/// over <see cref="ProjectSession"/>: the host loads and compiles, this adds what only an MCP server needs --
/// the <see cref="PathGuard"/> refusals (on the loaded project, then on the compiled DAG), the MCP rewrite of
/// load-error hints, and the MCP wording of a bad <c>vars</c>. Handlers must be console-free except for
/// <see cref="EmitAdvisory"/>: notices/warnings ride the envelope result instead.</summary>
internal static class ProjectPhases
{
    private static readonly PzHost DefaultHost = new();

    /// <summary>The warm session cache of a long-lived `pz serve`; null for `pz mcp`, which opens afresh per call.</summary>
    internal static Serving.SessionCache? Cache { get; set; }

    /// <summary>The policy actor every tool call acts as. The server is the agent; `pz serve --actor human` is the
    /// operator's explicit choice for a server only they can reach.</summary>
    internal static Pz.Core.Policy.PolicyActor Actor { get; set; } = Pz.Core.Policy.PolicyActor.Agent;

    /// <summary>Registry options for a handler that opens connectors: the registry's advisories
    /// (<c>--no-lock-check</c>, a connector package's own <c>warn</c>) go to the server's stderr, as they always
    /// have, never to the protocol stream.</summary>
    internal static readonly RegistryOptions RegistryOptions = new(OnMessage: EmitAdvisory);

    internal static void EmitAdvisory(HostMessage message)
    {
        if (message.Kind == HostMessageKind.Advisory)
        {
            Console.Error.WriteLine($"warning: {message.Text}");
        }
    }

    /// <summary>Loads the project through <paramref name="host"/> (hints rewritten for a caller with no shell)
    /// and refuses an escaping localfiles path in it. <paramref name="onMessage"/> receives every message the session
    /// produces (default: the advisories to stderr, see <see cref="EmitAdvisory"/>). Throws <see cref="PzValidationException"/> with the
    /// aggregate error list -- callers turn that into an error envelope.</summary>
    internal static ProjectSession Open(
        PzHost host, string projectDir, string? varsJson = null, Action<HostMessage>? onMessage = null)
    {
        ProjectSession OpenFresh()
        {
            var opened = host.Open(projectDir, new OpenOptions(
                ParseVars(varsJson), RewriteHint, onMessage ?? EmitAdvisory, Actor: Actor));
            if (!opened.Ok)
            {
                throw new PzValidationException(DiagnosticMapper.ToErrors(opened.Errors));
            }

            var session = opened.Value!;
            ThrowOnPathEscapes(session.Project, projectDir);
            return session;
        }

        // Only a call with nothing of its own (no vars, no message callback) can share a session.
        return Cache is { } cache && varsJson is null && onMessage is null
            ? cache.GetOrOpen(projectDir, OpenFresh)
            : OpenFresh();
    }

    /// <summary>Compiles an opened session, then refuses an escaping path in the DAG: a pipeline's own
    /// source()/sink() options, and anything a vars override feeds into them, are only visible there. With
    /// <paramref name="anchor"/> the project is anchored to its directory before it compiles, as `pz plan`
    /// does.</summary>
    internal static (CompiledProject Compiled, IReadOnlyList<string> Notices) Compile(ProjectSession session, bool anchor)
    {
        return Cache is { } cache
            ? cache.GetOrCompile(session, anchor, () => CompileFresh(session, anchor))
            : CompileFresh(session, anchor);
    }

    private static (CompiledProject Compiled, IReadOnlyList<string> Notices) CompileFresh(ProjectSession session, bool anchor)
    {
        var compiled = session.Compile(new CompileOptions(anchor));
        if (!compiled.Ok)
        {
            throw new PzValidationException(DiagnosticMapper.ToErrors(compiled.Errors));
        }

        if (PathGuard.FindEscapes(compiled.Value!.Dag, session.ProjectDir) is { Count: > 0 } escapes)
        {
            throw new PzValidationException(escapes);
        }

        return (compiled.Value!, [.. compiled.Notices]);
    }

    /// <summary>Phases load→compile exactly as the CLI verbs compose them, over the default host. Throws
    /// PzValidationException with the aggregate error list. With <paramref name="anchor"/> the returned
    /// project (and the DAG's nodes) carry the project-directory anchor.</summary>
    internal static (PzProject Project, CompiledDag Dag, IReadOnlyList<string> Notices) LoadAndCompile(
        string projectDir, bool anchor = false, string? varsJson = null)
    {
        var session = Open(DefaultHost, projectDir, varsJson);
        var (compiled, notices) = Compile(session, anchor);
        return (compiled.Project, compiled.Dag, notices);
    }

    /// <summary>Bare load, no compile -- for handlers that only need connections/pipelines metadata
    /// (pz_connector_reference, pz_state) or want project-level info even when compile itself would
    /// fail (pz_project_overview's fallback). Throws PzValidationException on a broken project.yml/
    /// connections.yml, exactly like <see cref="Open"/>.</summary>
    internal static PzProject Load(string projectDir) => Open(DefaultHost, projectDir).Project;

    /// <summary>The raw <c>vars</c> JSON object as the overrides <see cref="ProjectLoader.Load"/> takes; null
    /// when absent. Anything but an object is PZ0102, as <c>--vars</c> is on the CLI.</summary>
    internal static Dictionary<string, object?>? ParseVars(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            using var document = System.Text.Json.JsonDocument.Parse(json);
            if (document.RootElement.ValueKind == System.Text.Json.JsonValueKind.Object)
            {
                return PzMcpServer.ToDictionary(document.RootElement);
            }
        }
        catch (System.Text.Json.JsonException)
        {
            // falls through to the one error below
        }

        throw new PzValidationException([new PzError(PzErrorCode.VarsInvalid,
            "vars must be a JSON object.", null, null, "pass vars as an object, e.g. {\"key\": 1}")]);
    }

    private static PzError RewriteHint(PzError error)
    {
        if (error.Hint is not { } hint)
        {
            return error;
        }

        if (hint.Contains("pz init", StringComparison.Ordinal))
        {
            return error with
            {
                Hint = "this directory is not a pz project -- call pz_init_project to scaffold one " +
                    "here, or ask the user to point the server at an existing project directory",
            };
        }

        if (error.Code == PzErrorCode.UndeclaredEnvVar)
        {
            // The restart is the non-obvious half: `pz mcp` snapshots the environment per call, but
            // from ITS OWN process, which inherited the client's environment at launch. Exporting the
            // variable in some other shell changes nothing until the server is restarted.
            return error with
            {
                Hint = hint + " An MCP server reads the environment of the process it was launched " +
                    "in, so ask the user to set it and restart the pz MCP server -- setting it " +
                    "elsewhere will not reach this server.",
            };
        }

        return error;
    }

    /// <summary>Every MCP tool that touches the project refuses an escaping localfiles path
    /// uniformly, through this one seam — see
    /// <see cref="PathGuard"/> for the posture. Same aggregate-exception shape as a load failure, so
    /// every handler's existing PzValidationException catch envelopes it with no extra code.</summary>
    private static void ThrowOnPathEscapes(PzProject project, string projectDir)
    {
        var escapes = PathGuard.FindEscapes(project, projectDir);
        if (escapes.Count > 0)
        {
            throw new PzValidationException(escapes);
        }
    }

    /// <summary>The same project-directory anchor Run/Plan/Validate/Retry apply: one rule, owned by the host.</summary>
    internal static PzProject InjectProjectDirectoryAnchor(PzProject project, string projectDir) =>
        ProjectSession.AnchorTo(project, projectDir);
}
