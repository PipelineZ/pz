using Pz.Diagnostics.Rendering;
using Pz.Host;
using System.CommandLine;
using System.Text.Json.Nodes;
using ModelContextProtocol.Server;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Validation;
using Pz.Cli.Rendering;
using Pz.Diagnostics.Events;
using Pz.Mcp;
using Pz.Mcp.ClientSetup;

namespace Pz.Cli.Commands;

/// <summary>`pz mcp`: serve this project over the Model Context Protocol on stdio.
/// stdout belongs to the protocol from here on — Console.Out is parked onto stderr BEFORE the
/// transport starts, so console-writing internals reused by handlers (InitCommand, a fresh preview) surface as
/// client-side logs instead of corrupting the wire. A run's own console output (its NDJSON events, notes and
/// summary lines) is written to stderr by name, by the run tools.</summary>
internal static class McpCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var allowRunOption = new Option<bool>("--allow-run")
        {
            Description = "Also expose pz_run/pz_retry/pz_run_results — lets a connected agent move real data",
        };
        var allowDataOption = new Option<bool>("--allow-data")
        {
            Description = "Also expose pz_preview/pz_staging_query — lets a connected agent read rows of your data " +
                "(they enter its context and its model provider); independent of --allow-run",
        };
        var command = new Command("mcp", "Serve this project to AI agents over the Model Context Protocol (stdio)");
        command.Options.Add(projectOption);
        command.Options.Add(allowRunOption);
        command.Options.Add(allowDataOption);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(allowRunOption), ct, parseResult.GetValue(allowDataOption)));
        command.Subcommands.Add(CreateInit());
        return command;
    }

    /// <summary>Known values of the <c>init</c> subcommand's positional <c>clients</c> argument -- also
    /// the list named in PZ0605's "no client and no --all" and "unknown client" error messages.</summary>
    private static readonly string[] KnownClients = ["vscode", "claude-code", "copilot-cli", "opencode"];

    private static Command CreateInit()
    {
        var clientsArgument = new Argument<string[]>("clients")
        {
            Description = "vscode | claude-code | copilot-cli | opencode (one or more)",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var allOption = new Option<bool>("--all") { Description = "Wire up all four clients" };
        var allowRunOption = new Option<bool>("--allow-run")
        {
            Description = "Bake --allow-run into every generated pz server entry, so the connected " +
                "client also gets pz_run/pz_retry/pz_run_results",
        };
        var allowDataOption = new Option<bool>("--allow-data")
        {
            Description = "Bake --allow-data into every generated pz server entry, so the connected " +
                "client also gets pz_preview/pz_staging_query (rows of your data enter its context)",
        };
        var skillLocationsOption = new Option<string?>("--skill-locations")
        {
            Description = "Comma-separated skill install locations (standard|claudecode|github|opencode), " +
                "or all|none (default: standard plus the locations implied by the chosen clients)",
        };
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var command = new Command("init",
            "Write MCP client config files (merge-preserving) and install the pz-pipelines skill, for " +
            "one or more AI clients (vscode, claude-code, copilot-cli, opencode)");
        command.Arguments.Add(clientsArgument);
        command.Options.Add(allOption);
        command.Options.Add(allowRunOption);
        command.Options.Add(allowDataOption);
        command.Options.Add(skillLocationsOption);
        command.Options.Add(projectOption);
        command.SetAction(parseResult => Init(
            parseResult.GetValue(clientsArgument) ?? [],
            parseResult.GetValue(allOption),
            parseResult.GetValue(allowRunOption),
            parseResult.GetValue(skillLocationsOption),
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            allowData: parseResult.GetValue(allowDataOption)));
        return command;
    }

    /// <summary>`pz mcp init`: writes each selected client's MCP config file
    /// (<see cref="ClientConfigWriter"/>, merge-preserving) and installs the `pz-pipelines` skill
    /// (<see cref="SkillInstaller"/>) into the locations that client implies (plus `standard`, always).
    /// <paramref name="homeOverride"/> exists ONLY for tests: the real CLI wiring always passes null, so
    /// copilot-cli's target resolves against the real <c>$HOME</c>/user profile -- tests pass a temp dir
    /// here instead, so no test run can ever touch a developer's real <c>~/.copilot</c>.
    ///
    /// <see cref="ClientConfigWriter.Apply"/> throws <see cref="PzConfigException"/> (PZ0605) on an
    /// unparseable existing config file -- this handler must catch it and render `error {ex.Error}` +
    /// <see cref="ExitCodes.ConfigError"/>, the same convention every other verb follows (e.g.
    /// <c>CleanCommand</c>, <c>CdcCommand</c>), rather than let it escape as an unhandled exception. An
    /// unrecognized <c>--skill-locations</c> token is validated up front (before any config file or skill
    /// is written) rather than silently ignored -- the no-silent-failures rule applies to usage input,
    /// not just runtime errors.</summary>
    internal static int Init(
        IReadOnlyList<string> clients, bool all, bool allowRun, string? skillLocationsCsv,
        string projectDir, string? homeOverride = null, bool allowData = false)
    {
        if (!all && clients.Count == 0)
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.McpClientConfigInvalid}: no client named -- pass one or more of " +
                $"{string.Join(", ", KnownClients)}, or --all");
            return ExitCodes.ConfigError;
        }

        var selected = all ? KnownClients : [.. clients.Distinct()];
        var unknownClient = selected.FirstOrDefault(c => !KnownClients.Contains(c));
        if (unknownClient is not null)
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.McpClientConfigInvalid}: unknown client '{unknownClient}' -- expected " +
                $"one of {string.Join(", ", KnownClients)}");
            return ExitCodes.ConfigError;
        }

        var impliedLocations = new List<string> { "standard" };
        foreach (var client in selected)
        {
            impliedLocations.Add(client switch
            {
                "claude-code" => "claudecode",
                "vscode" or "copilot-cli" => "github",
                "opencode" => "opencode",
                _ => "standard",
            });
        }

        if (!TryResolveSkillLocations(skillLocationsCsv, impliedLocations, out var skillLocations, out var badLocation))
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.McpClientConfigInvalid}: unknown --skill-locations value '{badLocation}' " +
                $"-- expected a comma-separated list of {string.Join(", ", SkillInstaller.Locations.Keys)}, " +
                "or all|none");
            return ExitCodes.ConfigError;
        }

        var home = homeOverride ?? Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);

        try
        {
            foreach (var client in selected)
            {
                var outcome = client switch
                {
                    "vscode" => ClientConfigWriter.Apply(
                        Path.Combine(projectDir, ".vscode", "mcp.json"), "servers", "pz",
                        entry => WriteVsCodeEntry(entry, allowRun, allowData)),
                    "claude-code" => ClientConfigWriter.Apply(
                        Path.Combine(projectDir, ".mcp.json"), "mcpServers", "pz",
                        entry => WriteClaudeCodeEntry(entry, allowRun, allowData)),
                    "copilot-cli" => ClientConfigWriter.Apply(
                        Path.Combine(home, ".copilot", "mcp-config.json"), "mcpServers", "pz",
                        entry => WriteCopilotCliEntry(entry, allowRun, allowData)),
                    "opencode" => ClientConfigWriter.Apply(
                        Path.Combine(projectDir, "opencode.json"), "mcp", "pz",
                        entry => WriteOpenCodeEntry(entry, allowRun, allowData)),
                    _ => throw new InvalidOperationException($"unreachable client '{client}'"),
                };
                Console.WriteLine(outcome.Replaced
                    ? $"updated pz entry in {outcome.File}"
                    : $"wrote {outcome.File}");
            }

            if (skillLocations.Count > 0)
            {
                foreach (var dir in SkillInstaller.Install(projectDir, skillLocations))
                {
                    Console.WriteLine($"installed pz-pipelines skill into {dir}");
                }
            }
        }
        catch (PzConfigException ex)
        {
            Console.Error.WriteLine($"error {ex.Error}");
            return ExitCodes.ConfigError;
        }

        return ExitCodes.Ok;
    }

    private static bool TryResolveSkillLocations(
        string? csv, List<string> implied, out IReadOnlyList<string> locations, out string? badToken)
    {
        badToken = null;

        if (csv is null)
        {
            locations = [.. implied.Distinct()];
            return true;
        }

        if (string.Equals(csv, "none", StringComparison.OrdinalIgnoreCase))
        {
            locations = [];
            return true;
        }

        if (string.Equals(csv, "all", StringComparison.OrdinalIgnoreCase))
        {
            locations = [.. SkillInstaller.Locations.Keys];
            return true;
        }

        var tokens = csv.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var unknownLocation = tokens.FirstOrDefault(t => !SkillInstaller.Locations.ContainsKey(t));
        if (unknownLocation is not null)
        {
            locations = [];
            badToken = unknownLocation;
            return false;
        }

        locations = tokens;
        return true;
    }

    private static void WriteVsCodeEntry(JsonObject entry, bool allowRun, bool allowData)
    {
        entry["type"] = "stdio";
        entry["command"] = "pz";
        entry["args"] = ArgsArray(allowRun, allowData);
    }

    private static void WriteClaudeCodeEntry(JsonObject entry, bool allowRun, bool allowData)
    {
        entry["command"] = "pz";
        entry["args"] = ArgsArray(allowRun, allowData);
    }

    private static void WriteCopilotCliEntry(JsonObject entry, bool allowRun, bool allowData)
    {
        entry["type"] = "local";
        entry["command"] = "pz";
        entry["args"] = ArgsArray(allowRun, allowData);
        entry["tools"] = new JsonArray(JsonValue.Create("*"));
    }

    private static void WriteOpenCodeEntry(JsonObject entry, bool allowRun, bool allowData)
    {
        var command = new JsonArray(JsonValue.Create("pz"), JsonValue.Create("mcp"));
        if (allowRun)
        {
            command.Add((JsonNode)JsonValue.Create("--allow-run"));
        }

        if (allowData)
        {
            command.Add((JsonNode)JsonValue.Create("--allow-data"));
        }

        entry["type"] = "local";
        entry["command"] = command;
        entry["enabled"] = true;
    }

    private static JsonArray ArgsArray(bool allowRun, bool allowData)
    {
        var args = new JsonArray(JsonValue.Create("mcp"));
        if (allowRun)
        {
            args.Add((JsonNode)JsonValue.Create("--allow-run"));
        }

        if (allowData)
        {
            args.Add((JsonNode)JsonValue.Create("--allow-data"));
        }

        return args;
    }

    internal static async Task<int> Execute(string projectDir, bool allowRun, CancellationToken ct, bool allowData = false)
    {
        Console.SetOut(Console.Error); // park stdout: the MCP transport owns the real stream
        var services = BuildServices();
        await using var server = McpServer.Create(
            new StdioServerTransport("pz"),
            PzMcpServer.CreateOptions(projectDir, services, allowRun, allowData: allowData));
        await server.RunAsync(ct);
        return ExitCodes.Ok;
    }

    /// <summary>The real (non-fake) <see cref="CliServices"/> wiring -- extracted so `pz mcp` itself and
    /// tests/Pz.Mcp.Tests's execution-tool tests share exactly one construction.</summary>
    internal static CliServices BuildServices() => new()
    {
        Host = new PzHost(),
        CreateStateStores = (project, dir) =>
        {
            var stores = new PzHost().OpenState(project, dir);
            stores.EnsureSchema();
            return new McpStateStores(stores.Watermarks, stores.SyncState, stores.Schemas, stores.Artifacts);
        },
        InitProject = InitProject,
        PreviewAsync = PreviewAsync,
    };

    /// <summary>The <see cref="CliServices.PreviewAsync"/> wiring: <see cref="PreviewFresh"/> with its notices
    /// dropped (stdout is the protocol, and a note has no field in the result), every failure mapped to the
    /// same PZ error `pz preview --fresh` prints.</summary>
    private static async Task<McpPreviewOutcome> PreviewAsync(McpPreviewRequest request, CancellationToken ct)
    {
        try
        {
            var result = await PreviewFresh.RunAsync(
                request.ProjectDir, request.VarsJson, request.Node, request.Limit, request.Slice, _ => { }, ct)
                .ConfigureAwait(false);
            return new McpPreviewOutcome(result, []);
        }
        catch (PzValidationException ex)
        {
            return new McpPreviewOutcome(null, ex.Errors);
        }
        catch (PreviewNodeFailedException ex)
        {
            return new McpPreviewOutcome(null, [ex.Error]);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new McpPreviewOutcome(null, [EngineFailureMapper.TryMap(ex) ?? new PzError(
                PzErrorCode.UnexpectedEngineFailure, $"pz preview failed: {ex.Message}", null, null, null)]);
        }
    }

    /// <summary>The <see cref="CliServices.InitProject"/> wiring: validates <paramref name="templateId"/>
    /// against <see cref="TemplateCatalog"/> (PZ0131, <see cref="PzErrorCode.InitTemplateUnknown"/>) and
    /// pre-checks "directory is empty" itself (PZ0603, <see cref="PzErrorCode.McpInitDirNotEmpty"/>) --
    /// both BEFORE calling <see cref="InitCommand"/>'s internals or touching the filesystem, and both
    /// against the caller's own arguments, so an invalid call fails on what it got wrong rather than on
    /// whatever <see cref="InitCommand.Execute"/> happens to check first. InitCommand's own not-empty
    /// check exists for the CLI's own PZ0130/console-error path, which doesn't produce a
    /// <see cref="PzError"/> this seam can return, and its own unknown-template check exists for the
    /// CLI's own PZ0131/console-error path for the same reason. Once past both checks, this calls
    /// <see cref="InitCommand.Execute"/> with exactly the arguments `pz init &lt;name&gt;` (or
    /// `pz init &lt;name&gt; --template &lt;id&gt;`) would receive if run from <paramref name="dir"/>'s
    /// parent directory -- <paramref name="name"/> is <paramref name="dir"/>'s own leaf, so
    /// <c>Path.GetFullPath(name, workingDir)</c> resolves back to <paramref name="dir"/> exactly, and
    /// project-name derivation (sanitization) stays InitCommand's, never reimplemented here.
    /// <paramref name="templateId"/> is looked up against the same <see cref="TemplateCatalog"/> the
    /// CLI's own `--template` flag selects, so the two front doors scaffold identically and default
    /// identically.</summary>
    private static IReadOnlyList<PzError> InitProject(string dir, string name, string templateId)
    {
        if (TemplateCatalog.Find(templateId) is null)
        {
            var known = string.Join(", ", TemplateCatalog.All.Select(t => t.Id));
            return [new PzError(PzErrorCode.InitTemplateUnknown,
                $"no built-in template named '{templateId}'.", null, null,
                $"pick one of: {known}")];
        }

        if (File.Exists(dir) || (Directory.Exists(dir) && Directory.EnumerateFileSystemEntries(dir).Any()))
        {
            return [new PzError(PzErrorCode.McpInitDirNotEmpty,
                $"target directory '{dir}' already exists and is not empty.", dir, null,
                "call pz_init_project against an empty project directory, or clear it first")];
        }

        var workingDir = Path.GetDirectoryName(dir) ?? dir;
        var exitCode = InitCommand.Execute(name, workingDir, templateId);
        return exitCode == ExitCodes.Ok
            ? []
            : [new PzError(PzErrorCode.McpInitDirNotEmpty,
                $"pz_init_project failed for '{dir}' (exit code {exitCode}) -- see server logs for details",
                dir, null, "check the directory path and try again")];
    }
}
