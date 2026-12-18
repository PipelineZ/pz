using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Serving;

/// <summary>What `pz serve` was asked to do beyond the tool set: the HTTP listen address, the bearer token (from
/// <c>PZ_SERVE_TOKEN</c> or a token file; null means none), extra allowed origins, and the policy actor.</summary>
public sealed record ServeOptions(
    string ListenHost = "127.0.0.1",
    int ListenPort = 7433,
    string? Token = null,
    IReadOnlyList<string>? AllowedOrigins = null,
    PolicyActor Actor = PolicyActor.Agent);

/// <summary>`pz serve`: the same tools as `pz mcp` (one <see cref="PzMcpServer.CreateOptions"/>), a warm
/// <see cref="SessionCache"/> in front of the project, and, for HTTP, the streamable MCP transport behind
/// <see cref="ServeGuard"/>. Runs never go through the warm session: a run opens its own, so crash isolation and the
/// one-DuckDB-connection rule are exactly `pz mcp`'s.</summary>
public static class ServeHost
{
    /// <summary>Installs the warm cache and the actor for this process. One serve per process.</summary>
    private static void Configure(ServeOptions options)
    {
        Handlers.ProjectPhases.Cache = new SessionCache();
        Handlers.ProjectPhases.Actor = options.Actor;
    }

    /// <summary>The tool surface and server options `pz serve --stdio` hands to the stdio transport.</summary>
    public static McpServerOptions CreateStdioOptions(
        string projectDir, PzHost pz, bool allowRun, bool allowData, ServeOptions options)
    {
        Configure(options);
        return PzMcpServer.CreateOptions(projectDir, pz, allowRun, allowData: allowData);
    }

    /// <summary>Starts the streamable-HTTP server and returns once it is listening. PZ0616 (as a
    /// <see cref="PzConfigException"/>) when the listen address is not loopback and no token is set.</summary>
    public static async Task<RunningServe> StartHttpAsync(
        string projectDir, PzHost pz, bool allowRun, bool allowData, ServeOptions options, CancellationToken ct)
    {
        if (ServeGuard.CheckListen(options.ListenHost, options.Token) is { } refused)
        {
            throw new PzConfigException(refused);
        }

        Configure(options);
        var tools = PzMcpServer.CreateOptions(projectDir, pz, allowRun, allowData: allowData);
        var guard = new ServeGuard(options.ListenHost, options.Token, options.AllowedOrigins);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls($"http://{FormatHost(options.ListenHost)}:{options.ListenPort}");
        builder.Services.AddMcpServer(server =>
        {
            server.ServerInfo = tools.ServerInfo;
            server.ToolCollection = tools.ToolCollection;
        }).WithHttpTransport(http =>
        {
            // A daemon an agent talks to for a while: initialize-handshake clients get a session (progress and
            // server-to-client messages need one); clients of the newer sessionless protocol are served per request.
            http.SessionMode = ModelContextProtocol.AspNetCore.HttpServerSessionMode.StatefulForInitializeClients;
        });

        var app = builder.Build();
        app.Use(async (context, next) =>
        {
            var request = context.Request;
            if (guard.Evaluate(request.Headers.Host, request.Headers.Origin, request.Headers.Authorization) is { } refusal)
            {
                context.Response.StatusCode = refusal.Status;
                if (refusal.Status == StatusCodes.Status401Unauthorized)
                {
                    context.Response.Headers.WWWAuthenticate = "Bearer";
                }

                context.Response.ContentType = "application/json";
                await context.Response.WriteAsync(Refusal(refusal.Message), ct).ConfigureAwait(false);
                return;
            }

            await next(context).ConfigureAwait(false);
        });
        app.MapMcp("/mcp");

        await app.StartAsync(ct).ConfigureAwait(false);
        var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        return new RunningServe(app, new Uri(address.Replace("[::]", "[::1]", StringComparison.Ordinal)));
    }

    private static string FormatHost(string host) => host.Contains(':') && !host.StartsWith('[') ? $"[{host}]" : host;

    /// <summary>The refusal body: the envelope every pz client already reads.</summary>
    private static string Refusal(string message)
    {
        var code = message[..message.IndexOf(':', StringComparison.Ordinal)];
        var text = message[(message.IndexOf(':', StringComparison.Ordinal) + 2)..];
        return ToolEnvelope.Errors([new PzError(code, text, null, null,
            "authenticate with the server's bearer token and call from an allowed origin")], applied: false);
    }

    /// <summary>A started HTTP server: where it listens, and how to stop it.</summary>
    public sealed class RunningServe(WebApplication app, Uri address) : IAsyncDisposable
    {
        public Uri Address { get; } = address;

        /// <summary>Completes when the server stops.</summary>
        public Task WaitForShutdownAsync(CancellationToken ct) => app.WaitForShutdownAsync(ct);

        public async ValueTask DisposeAsync()
        {
            await app.StopAsync().ConfigureAwait(false);
            await app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
