using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Pz.Host;

namespace Pz.Lsp;

/// <summary>A request the server answers with a JSON-RPC error.</summary>
public sealed class LspRequestException(int code, string message) : Exception(message)
{
    public int Code { get; } = code;
}

/// <summary>The <c>pz lsp</c> server: LSP 3.17 over a pair of streams. Stdout carries only frames, because
/// nothing this class reaches writes the console (the host never does); what the server has to say about itself
/// goes to <c>log</c>. Messages are handled in arrival order so a request always sees every earlier
/// notification; the one thing that runs behind the loop is a project analysis, which publishes its
/// diagnostics when it finishes and is superseded by a newer one.</summary>
public sealed partial class LspServer(Stream input, Stream output, TextWriter? log = null, PzHost? host = null)
{
    private readonly LspFrameWriter _writer = new(output);
    private readonly PzHost _host = host ?? new PzHost();
    private readonly Dictionary<string, OpenDocument> _docs = new(StringComparer.Ordinal);
    private bool _initialized;
    private bool _shutdown;
    private bool _exit;

    /// <summary>Serves until <c>exit</c> or end of input; returns the process exit code: 0 after a
    /// <c>shutdown</c>, 1 otherwise (a missing shutdown, a broken stream).</summary>
    public async Task<int> RunAsync(CancellationToken ct = default)
    {
        var reader = new LspFrameReader(input);
        try
        {
            while (!_exit)
            {
                byte[]? body;
                try
                {
                    body = await reader.ReadAsync(ct).ConfigureAwait(false);
                }
                catch (LspProtocolException ex)
                {
                    Log($"protocol error: {ex.Message}");
                    return 1;
                }

                if (body is null)
                {
                    break;
                }

                await HandleFrameAsync(body, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        finally
        {
            await StopAnalysesAsync().ConfigureAwait(false);
        }

        return _shutdown ? 0 : 1;
    }

    private async Task HandleFrameAsync(byte[] body, CancellationToken ct)
    {
        JsonNode? message;
        try
        {
            message = JsonNode.Parse(body);
        }
        catch (JsonException)
        {
            await SendErrorAsync(null, -32700, "the message is not valid JSON").ConfigureAwait(false);
            return;
        }

        if (message is not JsonObject obj)
        {
            await SendErrorAsync(null, -32600, "the message is not a JSON-RPC object").ConfigureAwait(false);
            return;
        }

        var method = obj["method"]?.GetValueKind() == JsonValueKind.String ? obj["method"]!.GetValue<string>() : null;
        if (method is null)
        {
            return; // a response to a request this server never sent
        }

        var id = obj["id"]?.DeepClone();
        var parameters = obj["params"] as JsonObject;
        try
        {
            if (id is null)
            {
                await HandleNotificationAsync(method, parameters, ct).ConfigureAwait(false);
                return;
            }

            if (!_initialized && method != "initialize")
            {
                throw new LspRequestException(-32002, "the server is not initialized");
            }

            if (_shutdown)
            {
                throw new LspRequestException(-32600, "the server is shutting down");
            }

            var result = await HandleRequestAsync(method, parameters, ct).ConfigureAwait(false);
            await SendAsync(new JsonObject { ["jsonrpc"] = "2.0", ["id"] = id, ["result"] = result }).ConfigureAwait(false);
        }
        catch (LspRequestException ex) when (id is not null)
        {
            await SendErrorAsync(id, ex.Code, ex.Message).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Log($"{method} failed: {ex.GetType().Name}: {ex.Message}");
            if (id is not null)
            {
                await SendErrorAsync(id, -32603, $"{method} failed: {ex.Message}").ConfigureAwait(false);
            }
        }
    }

    private async Task<JsonNode?> HandleRequestAsync(string method, JsonObject? p, CancellationToken ct)
    {
        switch (method)
        {
            case "initialize":
                _initialized = true;
                return Initialize(p);
            case "shutdown":
                _shutdown = true;
                await StopAnalysesAsync().ConfigureAwait(false);
                return null;
            case "textDocument/codeAction":
                return CodeActions(p);
            case "textDocument/hover":
                return Hover(p);
            case "textDocument/completion":
                return Completion(p);
            case "textDocument/definition":
                return Definition(p);
            default:
                throw new LspRequestException(-32601, $"method '{method}' is not supported");
        }
    }

    private async Task HandleNotificationAsync(string method, JsonObject? p, CancellationToken ct)
    {
        switch (method)
        {
            case "exit":
                _exit = true;
                break;
            case "initialized":
            case "$/cancelRequest":
            case "$/setTrace":
                break;
            default:
                if (_initialized && !_shutdown)
                {
                    await HandleDocumentNotificationAsync(method, p, ct).ConfigureAwait(false);
                }

                break;
        }
    }

    private static JsonObject Initialize(JsonObject? p) => new()
    {
        ["capabilities"] = new JsonObject
        {
            ["positionEncoding"] = "utf-16",
            ["textDocumentSync"] = new JsonObject
            {
                ["openClose"] = true,
                ["change"] = 2,
                ["save"] = new JsonObject { ["includeText"] = false },
            },
            ["hoverProvider"] = true,
            ["definitionProvider"] = true,
            ["completionProvider"] = new JsonObject { ["triggerCharacters"] = new JsonArray("(", "'", "\"", ".") },
            ["codeActionProvider"] = new JsonObject { ["codeActionKinds"] = new JsonArray("quickfix") },
        },
        ["serverInfo"] = new JsonObject
        {
            ["name"] = "pz",
            ["version"] = typeof(LspServer).Assembly.GetName().Version?.ToString() ?? "0",
        },
    };

    private Task SendAsync(JsonObject message) =>
        _writer.WriteAsync(Encoding.UTF8.GetBytes(message.ToJsonString()));

    private Task SendErrorAsync(JsonNode? id, int code, string message) => SendAsync(new JsonObject
    {
        ["jsonrpc"] = "2.0",
        ["id"] = id,
        ["error"] = new JsonObject { ["code"] = code, ["message"] = message },
    });

    private Task NotifyAsync(string method, JsonObject parameters) =>
        SendAsync(new JsonObject { ["jsonrpc"] = "2.0", ["method"] = method, ["params"] = parameters });

    private void Log(string line) => log?.WriteLine($"pz lsp: {line}");

    internal static string? PathOf(string uri) =>
        Uri.TryCreate(uri, UriKind.Absolute, out var u) && u.IsFile ? u.LocalPath : null;

    internal static string UriOf(string path) => new Uri(Path.GetFullPath(path)).AbsoluteUri;

    /// <summary>The nearest directory at or above <paramref name="path"/> that holds a project.yml.</summary>
    internal static string? FindProjectRoot(string path)
    {
        var dir = Directory.Exists(path) ? path : Path.GetDirectoryName(path);
        while (!string.IsNullOrEmpty(dir))
        {
            if (File.Exists(Path.Combine(dir, "project.yml")))
            {
                return dir;
            }

            dir = Path.GetDirectoryName(dir);
        }

        return null;
    }

    private sealed class OpenDocument(string uri, string path, int version, TextBuffer buffer)
    {
        public string Uri { get; } = uri;

        public string Path { get; } = path;

        public int Version { get; set; } = version;

        public TextBuffer Buffer { get; } = buffer;
    }

    private async Task HandleDocumentNotificationAsync(string method, JsonObject? p, CancellationToken ct)
    {
        var doc = p?["textDocument"] as JsonObject;
        var uri = doc?["uri"]?.GetValue<string>();
        if (uri is null)
        {
            return;
        }

        switch (method)
        {
            case "textDocument/didOpen":
                if (PathOf(uri) is { } path)
                {
                    _docs[uri] = new OpenDocument(uri, path, doc!["version"]?.GetValue<int>() ?? 0,
                        new TextBuffer(doc["text"]?.GetValue<string>() ?? ""));
                    await ScheduleAnalysisAsync(path).ConfigureAwait(false);
                }

                break;
            case "textDocument/didChange":
                if (_docs.TryGetValue(uri, out var open))
                {
                    open.Version = doc!["version"]?.GetValue<int>() ?? open.Version;
                    foreach (var change in p!["contentChanges"]?.AsArray() ?? [])
                    {
                        var range = change?["range"] as JsonObject;
                        open.Buffer.Replace(
                            (int?)range?["start"]?["line"], (int?)range?["start"]?["character"] ?? 0,
                            (int?)range?["end"]?["line"] ?? 0, (int?)range?["end"]?["character"] ?? 0,
                            change?["text"]?.GetValue<string>() ?? "");
                    }

                    await ScheduleAnalysisAsync(open.Path, debounce: true).ConfigureAwait(false);
                }

                break;
            case "textDocument/didSave":
                if (PathOf(uri) is { } saved)
                {
                    await ScheduleAnalysisAsync(saved).ConfigureAwait(false);
                }

                break;
            case "textDocument/didClose":
                // A closed buffer is the saved file again (an unsaved edit was discarded).
                if (_docs.Remove(uri, out var closed))
                {
                    await ScheduleAnalysisAsync(closed.Path).ConfigureAwait(false);
                }

                break;
        }
    }
}
