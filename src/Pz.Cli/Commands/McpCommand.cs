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
/// stdout belongs to the protocol from here on. Nothing a tool handler reaches writes to the console on its
/// own (the host returns data), so nothing parks <c>Console.Out</c>: what a tool says for a client's log (a run's
/// NDJSON events, notes and summary lines, a scaffold's lines, advisories) it writes to stderr by name.</summary>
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
        // The server is always the agent actor, whatever --actor or PZ_ACTOR say; --env / PZ_ENV pick the rules.
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(allowRunOption), ct, parseResult.GetValue(allowDataOption))));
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
            SharedInputHelpers.WriteErrors([ex.Error]);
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
        await using var server = McpServer.Create(
            new StdioServerTransport("pz"),
            PzMcpServer.CreateOptions(
                projectDir, new PzHost(new HostOptions { Environment = PolicyArgs.EnvValue }), allowRun, allowData: allowData));
        await server.RunAsync(ct);
        return ExitCodes.Ok;
    }
}
