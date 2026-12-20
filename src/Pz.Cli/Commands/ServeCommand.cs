using System.CommandLine;
using ModelContextProtocol.Server;
using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Host;
using Pz.Host.Policy;
using Pz.Mcp.Serving;

namespace Pz.Cli.Commands;

/// <summary>`pz serve`: the same tools as `pz mcp`, as a long-lived server with a warm project session, over stdio
/// or streamable HTTP. `pz mcp` stays the short-lived, stdio-only verb a client spawns; this one is for a daemon an
/// operator starts. The gates are the same (<c>--allow-run</c>, <c>--allow-data</c>, policy.yml). On stdio stdout
/// carries only protocol frames; on HTTP nothing is written to stdout either, and the listening address goes to
/// stderr.</summary>
internal static class ServeCommand
{
    private const string TokenVariable = "PZ_SERVE_TOKEN";

    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var allowRunOption = new Option<bool>("--allow-run")
        {
            Description = "Also expose pz_run/pz_retry/pz_run_results — lets a connected agent move real data",
        };
        var allowDataOption = new Option<bool>("--allow-data")
        {
            Description = "Also expose pz_preview/pz_staging_query/pz_profile — lets a connected agent read rows of your data",
        };
        var stdioOption = new Option<bool>("--stdio") { Description = "Serve over stdio (default when stdin is redirected)" };
        var httpOption = new Option<bool>("--http") { Description = "Serve streamable HTTP at /mcp (default when stdin is a terminal)" };
        var listenOption = new Option<string?>("--listen")
        {
            Description = "HTTP listen address, host:port (default 127.0.0.1:7433). A non-loopback host needs " +
                $"{TokenVariable} (or --token-file): every request must then carry it as a bearer token",
        };
        var tokenFileOption = new Option<string?>("--token-file") { Description = $"Read the bearer token from this file instead of {TokenVariable}" };
        var originOption = new Option<string[]>("--allow-origin")
        {
            Description = "Also accept this Origin (scheme://host[:port]); repeatable. Loopback pages are accepted on a loopback listener",
        };
        var command = new Command("serve",
            "Serve this project to AI agents as a long-lived MCP server (stdio or streamable HTTP) with a warm project session");
        command.Options.Add(projectOption);
        command.Options.Add(allowRunOption);
        command.Options.Add(allowDataOption);
        command.Options.Add(stdioOption);
        command.Options.Add(httpOption);
        command.Options.Add(listenOption);
        command.Options.Add(tokenFileOption);
        command.Options.Add(originOption);
        // The policy actor is the global --actor / PZ_ACTOR: agent unless the operator says human, as for every verb.
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(allowRunOption), parseResult.GetValue(allowDataOption),
            parseResult.GetValue(httpOption) || (!parseResult.GetValue(stdioOption) && !Console.IsInputRedirected),
            parseResult.GetValue(listenOption), parseResult.GetValue(tokenFileOption),
            parseResult.GetValue(originOption) ?? [], ct)));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, bool allowRun, bool allowData, bool http, string? listen, string? tokenFile,
        IReadOnlyList<string> allowedOrigins, CancellationToken ct, Action<Uri>? onListening = null)
    {
        var pz = new PzHost(new HostOptions { Environment = PolicyArgs.EnvValue });
        var actor = PolicyArgs.ActorValue ?? PolicyActor.Agent;

        if (!http)
        {
            var stdioOptions = ServeHost.CreateStdioOptions(projectDir, pz, allowRun, allowData, new ServeOptions(Actor: actor));
            await using var server = McpServer.Create(new StdioServerTransport("pz"), stdioOptions);
            await server.RunAsync(ct);
            return ExitCodes.Ok;
        }

        if (!TryParseListen(listen, out var host, out var port))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --listen must be host:port (for example 127.0.0.1:7433), got '{listen}'");
            return ExitCodes.ConfigError;
        }

        var token = tokenFile is not null
            ? (await File.ReadAllTextAsync(tokenFile, ct)).Trim()
            : Environment.GetEnvironmentVariable(TokenVariable);
        try
        {
            await using var running = await ServeHost.StartHttpAsync(
                projectDir, pz, allowRun, allowData, new ServeOptions(host, port, token, allowedOrigins, actor), ct);
            Console.Error.WriteLine($"pz serve: listening on {new Uri(running.Address, "/mcp")}");
            onListening?.Invoke(running.Address);
            await running.WaitForShutdownAsync(ct);
            return ExitCodes.Ok;
        }
        catch (PzConfigException ex)
        {
            Console.Error.WriteLine($"error {ex.Error.Code}: {ex.Error.Message}");
            if (ex.Error.Hint is { } hint) { Console.Error.WriteLine($"  {hint}"); }
            return ExitCodes.ConfigError;
        }
        catch (OperationCanceledException)
        {
            return ExitCodes.Ok;
        }
    }

    internal static bool TryParseListen(string? listen, out string host, out int port)
    {
        host = "127.0.0.1";
        port = 7433;
        if (string.IsNullOrEmpty(listen)) { return true; }
        var colon = listen.LastIndexOf(':');
        if (colon < 0) { return false; }
        var hostPart = listen[..colon].Trim('[', ']');
        if (hostPart.Length > 0) { host = hostPart; }
        return int.TryParse(listen[(colon + 1)..], out port) && port is >= 0 and <= 65535;
    }
}
