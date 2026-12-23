using System.IO.Pipes;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Channels;
using Pz.Lsp;

namespace Pz.Lsp.Tests;

/// <summary>A client for the server over in-process anonymous pipes. Everything the server writes goes through
/// <see cref="LspFrameReader"/>, so a byte on stdout that is not part of a valid frame fails the test.</summary>
internal sealed class LspHarness : IAsyncDisposable
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);
    private readonly AnonymousPipeServerStream _toServer = new(PipeDirection.Out);
    private readonly AnonymousPipeServerStream _fromServer = new(PipeDirection.In);
    private readonly Channel<JsonObject> _incoming = Channel.CreateUnbounded<JsonObject>();
    private readonly List<JsonObject> _backlog = [];
    private readonly LspFrameWriter _writer;
    private readonly Task<int> _server;
    private readonly Task _pump;
    private int _nextId = 1;

    public LspHarness(StringWriter? log = null)
    {
        var serverIn = new AnonymousPipeClientStream(PipeDirection.In, _toServer.ClientSafePipeHandle);
        var serverOut = new AnonymousPipeClientStream(PipeDirection.Out, _fromServer.ClientSafePipeHandle);
        _writer = new LspFrameWriter(_toServer);
        _server = Task.Run(async () =>
        {
            try
            {
                return await new LspServer(serverIn, serverOut, log ?? new StringWriter()).RunAsync();
            }
            finally
            {
                await serverOut.DisposeAsync(); // the client sees end of output, as it would when the process exits
            }
        });
        _pump = Task.Run(async () =>
        {
            var reader = new LspFrameReader(_fromServer);
            while (await reader.ReadAsync(CancellationToken.None) is { } body)
            {
                await _incoming.Writer.WriteAsync((JsonObject)JsonNode.Parse(body)!);
            }

            _incoming.Writer.Complete();
        });
    }

    public Task SendRawAsync(string json) => _writer.WriteAsync(Encoding.UTF8.GetBytes(json));

    public Task NotifyAsync(string method, JsonObject p) =>
        SendRawAsync(new JsonObject { ["jsonrpc"] = "2.0", ["method"] = method, ["params"] = p }.ToJsonString());

    public async Task<JsonObject> RequestAsync(string method, JsonObject? p = null)
    {
        var id = _nextId++;
        await SendRawAsync(new JsonObject { ["jsonrpc"] = "2.0", ["id"] = id, ["method"] = method, ["params"] = p }.ToJsonString());
        return await WaitAsync(m => m["id"]?.GetValue<int>() == id && m["method"] is null);
    }

    public async Task<JsonObject> WaitAsync(Func<JsonObject, bool> match)
    {
        using var cts = new CancellationTokenSource(Timeout);
        while (true)
        {
            var hit = _backlog.FirstOrDefault(match);
            if (hit is not null)
            {
                _backlog.Remove(hit);
                return hit;
            }

            _backlog.Add(await _incoming.Reader.ReadAsync(cts.Token));
        }
    }

    public Task<JsonObject> WaitNotificationAsync(string method, Func<JsonObject, bool>? match = null) =>
        WaitAsync(m => m["method"]?.GetValue<string>() == method && m["id"] is null && (match?.Invoke(m["params"]!.AsObject()) ?? true));

    public async Task<JsonObject> InitializeAsync(string? rootPath)
    {
        var response = await RequestAsync("initialize", new JsonObject
        {
            ["processId"] = null,
            ["rootUri"] = rootPath is null ? null : LspServer.UriOf(rootPath),
            ["capabilities"] = new JsonObject(),
        });
        await NotifyAsync("initialized", new JsonObject());
        return response;
    }

    public Task<int> ExitCodeAsync() => _server.WaitAsync(Timeout);

    public async Task<int> ShutdownAndExitAsync()
    {
        await RequestAsync("shutdown");
        await NotifyAsync("exit", new JsonObject());
        return await _server.WaitAsync(Timeout);
    }

    public Task OpenAsync(string path, string text, int version = 1) =>
        NotifyAsync("textDocument/didOpen", new JsonObject
        {
            ["textDocument"] = new JsonObject
            {
                ["uri"] = LspServer.UriOf(path), ["languageId"] = "plaintext", ["version"] = version, ["text"] = text,
            },
        });

    /// <summary>Replaces the whole buffer, as an editor does on a full-text change.</summary>
    public Task ChangeAsync(string path, string text, int version) =>
        NotifyAsync("textDocument/didChange", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = LspServer.UriOf(path), ["version"] = version },
            ["contentChanges"] = new JsonArray(new JsonObject { ["text"] = text }),
        });

    public Task SaveAsync(string path) =>
        NotifyAsync("textDocument/didSave", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = LspServer.UriOf(path) },
        });

    public async ValueTask DisposeAsync()
    {
        _toServer.Dispose();
        try
        {
            await _server.WaitAsync(TimeSpan.FromSeconds(10));
            await _pump.WaitAsync(TimeSpan.FromSeconds(10));
        }
        catch (TimeoutException)
        {
        }

        _fromServer.Dispose();
    }
}
