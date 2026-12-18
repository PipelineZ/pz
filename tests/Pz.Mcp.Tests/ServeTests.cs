using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Pz.Core.Validation;
using Pz.Host;
using Pz.Mcp.Serving;

namespace Pz.Mcp.Tests;

public sealed class ServeGuardTests
{
    [Theory]
    [InlineData("127.0.0.1", true)]
    [InlineData("localhost", true)]
    [InlineData("[::1]", true)]
    [InlineData("::1", true)]
    [InlineData("0.0.0.0", false)]
    [InlineData("::", false)]
    [InlineData("10.1.2.3", false)]
    [InlineData("pz.example.com", false)]
    public void Only_loopback_names_and_addresses_are_loopback(string host, bool loopback) =>
        Assert.Equal(loopback, ServeGuard.IsLoopbackHost(host));

    [Fact]
    public void A_non_loopback_listener_is_refused_without_a_token_and_allowed_with_one()
    {
        Assert.Equal(PzErrorCode.ServeListenRefused, ServeGuard.CheckListen("0.0.0.0", null)?.Code);
        Assert.Equal(PzErrorCode.ServeListenRefused, ServeGuard.CheckListen("0.0.0.0", "")?.Code);
        Assert.Null(ServeGuard.CheckListen("0.0.0.0", "secret"));
        Assert.Null(ServeGuard.CheckListen("127.0.0.1", null));
    }

    [Fact]
    public void A_configured_token_is_required_and_compared_exactly()
    {
        var guard = new ServeGuard("127.0.0.1", "s3cret");
        Assert.Equal(401, guard.Evaluate("127.0.0.1:7433", null, null)?.Status);
        Assert.Equal(401, guard.Evaluate("127.0.0.1:7433", null, "Bearer wrong")?.Status);
        Assert.Equal(401, guard.Evaluate("127.0.0.1:7433", null, "Basic s3cret")?.Status);
        Assert.Null(guard.Evaluate("127.0.0.1:7433", null, "Bearer s3cret"));
        Assert.DoesNotContain("s3cret", guard.Evaluate("127.0.0.1", null, "Bearer wrong")!.Value.Message);
    }

    [Fact]
    public void A_loopback_listener_refuses_a_foreign_origin_and_a_rebound_host()
    {
        var guard = new ServeGuard("127.0.0.1", null, ["https://app.example.com/"]);
        Assert.Null(guard.Evaluate("127.0.0.1:7433", null, null));
        Assert.Null(guard.Evaluate("localhost:7433", "http://localhost:3000", null));
        Assert.Null(guard.Evaluate("127.0.0.1:7433", "https://app.example.com", null));
        Assert.Equal(403, guard.Evaluate("127.0.0.1:7433", "https://evil.example", null)?.Status);
        Assert.Equal(403, guard.Evaluate("evil.example:7433", null, null)?.Status);
    }

    [Fact]
    public void A_non_loopback_listener_accepts_only_listed_origins()
    {
        var guard = new ServeGuard("0.0.0.0", "t", ["https://app.example.com"]);
        Assert.Equal(403, guard.Evaluate("pz.example.com", "http://localhost:3000", "Bearer t")?.Status);
        Assert.Null(guard.Evaluate("pz.example.com", "https://app.example.com", "Bearer t"));
        Assert.Null(guard.Evaluate("pz.example.com", null, "Bearer t"));
    }
}

public sealed class ServeHttpTests
{
    private static async Task<McpClient> ConnectHttp(Uri address, string? token = null)
    {
        var http = new HttpClient();
        var transport = new HttpClientTransport(new HttpClientTransportOptions
        {
            Endpoint = new Uri(address, "/mcp"),
            AdditionalHeaders = token is null ? null : new Dictionary<string, string> { ["Authorization"] = "Bearer " + token },
        }, http);
        return await McpClient.CreateAsync(transport);
    }

    [Fact]
    public async Task Http_serves_the_tool_surface_with_structured_content_and_honours_the_gates()
    {
        using var p = new TempProject();
        await using var serve = await ServeHost.StartHttpAsync(
            p.Dir, new PzHost(), allowRun: false, allowData: false,
            new ServeOptions(ListenPort: 0), CancellationToken.None);
        await using var client = await ConnectHttp(serve.Address);

        var names = (await client.ListToolsAsync()).Select(t => t.Name).ToHashSet();
        Assert.Contains("pz_compile", names);
        Assert.DoesNotContain("pz_run", names);
        Assert.DoesNotContain("pz_preview", names);

        var result = await client.CallToolAsync("pz_compile", new Dictionary<string, object?>());
        Assert.NotNull(result.StructuredContent);
        Assert.True(result.StructuredContent!.Value.GetProperty("ok").GetBoolean());
    }

    [Fact]
    public async Task Http_refuses_a_request_without_the_token_or_from_a_foreign_origin()
    {
        using var p = new TempProject();
        await using var serve = await ServeHost.StartHttpAsync(
            p.Dir, new PzHost(), false, false, new ServeOptions(ListenPort: 0, Token: "tok"), CancellationToken.None);
        using var http = new HttpClient();
        var url = new Uri(serve.Address, "/mcp");

        using var anonymous = await http.PostAsync(url, new StringContent("{}"));
        Assert.Equal(HttpStatusCode.Unauthorized, anonymous.StatusCode);
        Assert.Contains(PzErrorCode.ServeRequestRefused, await anonymous.Content.ReadAsStringAsync());

        using var foreign = new HttpRequestMessage(HttpMethod.Post, url) { Content = new StringContent("{}") };
        foreign.Headers.Authorization = new AuthenticationHeaderValue("Bearer", "tok");
        foreign.Headers.Add("Origin", "https://evil.example");
        using var forbidden = await http.SendAsync(foreign);
        Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

        await using var authed = await ConnectHttp(serve.Address, "tok");
        Assert.NotEmpty(await authed.ListToolsAsync());
    }

    [Fact]
    public async Task A_non_loopback_listen_without_a_token_does_not_start()
    {
        using var p = new TempProject();
        var ex = await Assert.ThrowsAsync<PzConfigException>(() => ServeHost.StartHttpAsync(
            p.Dir, new PzHost(), false, false, new ServeOptions("0.0.0.0", 0), CancellationToken.None));
        Assert.Equal(PzErrorCode.ServeListenRefused, ex.Error.Code);
    }

    [Fact]
    public async Task A_run_reports_progress_and_the_warm_session_follows_edits()
    {
        using var p = new TempProject();
        await using var serve = await ServeHost.StartHttpAsync(
            p.Dir, new PzHost(), allowRun: true, allowData: false, new ServeOptions(ListenPort: 0), CancellationToken.None);
        await using var client = await ConnectHttp(serve.Address);

        var before = await NodeNames(client);
        Assert.DoesNotContain("added_later", before);
        p.WritePipeline("added_later", "select 1 as one");
        Assert.Contains("added_later", await NodeNames(client));

        var started = new TaskCompletionSource<ProgressNotificationValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        var progress = new CollectingProgress(started);
        var run = await client.CallToolAsync(
            "pz_run", new Dictionary<string, object?> { ["all"] = true }, progress);
        Assert.True(run.StructuredContent!.Value.TryGetProperty("ok", out _));

        // The run-start notification precedes the result on the wire, but the client may hand notifications to
        // IProgress out of order, so the gate opens on the run-start message itself, not on whichever came first.
        var runStart = await started.Task.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.StartsWith("run ", runStart.Message);
        Assert.True(runStart.Total > 0);
    }

    private sealed class CollectingProgress(TaskCompletionSource<ProgressNotificationValue> started)
        : IProgress<ProgressNotificationValue>
    {
        public void Report(ProgressNotificationValue value)
        {
            if (value.Message?.StartsWith("run ", StringComparison.Ordinal) == true) started.TrySetResult(value);
        }
    }

    private static async Task<List<string>> NodeNames(McpClient client)
    {
        var result = await client.CallToolAsync("pz_compile", new Dictionary<string, object?>());
        return [.. result.StructuredContent!.Value.GetProperty("result").GetProperty("nodes")
            .EnumerateArray().Select(n => n.GetProperty("name").GetString()!)];
    }
}

public sealed class SessionCacheTests
{
    [Fact]
    public void A_session_is_reused_until_a_project_input_changes()
    {
        using var p = new TempProject();
        var cache = new SessionCache();
        var host = new PzHost();
        var opens = 0;
        ProjectSession Open()
        {
            opens++;
            return Handlers.ProjectPhases.Open(host, p.Dir);
        }

        var first = cache.GetOrOpen(p.Dir, Open);
        Assert.Same(first, cache.GetOrOpen(p.Dir, Open));
        Assert.Equal((1, 1), (cache.Hits, cache.Misses));

        p.WritePipeline("another", "select 2 as two");
        Assert.NotSame(first, cache.GetOrOpen(p.Dir, Open));
        Assert.Equal(2, opens);

        // Outputs and run state are not inputs: writing under .pz does not drop the session.
        Directory.CreateDirectory(Path.Combine(p.Dir, ".pz"));
        File.WriteAllText(Path.Combine(p.Dir, ".pz", "noise.yml"), "x: 1");
        var again = cache.GetOrOpen(p.Dir, Open);
        Assert.Same(again, cache.GetOrOpen(p.Dir, Open));
    }
}
