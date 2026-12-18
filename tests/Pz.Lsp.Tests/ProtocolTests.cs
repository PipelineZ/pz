using System.Text;
using System.Text.Json.Nodes;
using Pz.Lsp;

namespace Pz.Lsp.Tests;

public sealed class ProtocolTests
{
    /// <summary>Hands the bytes back <paramref name="chunk"/> at a time, as a pipe under load would.</summary>
    private sealed class ChunkedStream(byte[] data, int chunk) : Stream
    {
        private int _at;

        public override int Read(byte[] buffer, int offset, int count)
        {
            var n = Math.Min(Math.Min(count, chunk), data.Length - _at);
            Array.Copy(data, _at, buffer, offset, n);
            _at += n;
            return n;
        }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private static byte[] Frame(string body) =>
        Encoding.UTF8.GetBytes($"Content-Length: {Encoding.UTF8.GetByteCount(body)}\r\n\r\n{body}");

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(7)]
    [InlineData(4096)]
    public async Task ReaderReassemblesFramesSplitAtAnyByteAndSplitsFramesSharingARead(int chunk)
    {
        // The middle frame has a multi-byte body: Content-Length counts bytes, not characters.
        string[] bodies = ["{\"a\":1}", "{\"s\":\"héllo 世界 \U0001F600\"}", "{\"c\":[1,2,3]}"];
        var data = bodies.SelectMany(Frame).ToArray();
        var reader = new LspFrameReader(new ChunkedStream(data, chunk));
        foreach (var expected in bodies)
        {
            Assert.Equal(expected, Encoding.UTF8.GetString((await reader.ReadAsync(default))!));
        }

        Assert.Null(await reader.ReadAsync(default));
    }

    [Fact]
    public async Task ReaderIgnoresOtherHeadersAndMatchesContentLengthCaseInsensitively()
    {
        var data = Encoding.ASCII.GetBytes("content-length: 2\r\nContent-Type: application/vscode-jsonrpc; charset=utf-8\r\n\r\n{}");
        var body = await new LspFrameReader(new MemoryStream(data)).ReadAsync(default);
        Assert.Equal("{}", Encoding.UTF8.GetString(body!));
    }

    [Theory]
    [InlineData("Content-Type: x\r\n\r\n{}")]
    [InlineData("Content-Length: abc\r\n\r\n{}")]
    [InlineData("Content-Length: 10\r\n\r\n{}")]
    [InlineData("Content-Length: 2\r\n")]
    public async Task ReaderRefusesAMalformedFrame(string raw)
    {
        var reader = new LspFrameReader(new MemoryStream(Encoding.ASCII.GetBytes(raw)));
        await Assert.ThrowsAsync<LspProtocolException>(async () => await reader.ReadAsync(default));
    }

    [Fact]
    public async Task ServerAnswersInitializeAndExitsZeroAfterShutdown()
    {
        await using var client = new LspHarness();
        var init = await client.InitializeAsync(null);
        var caps = init["result"]!["capabilities"]!;
        Assert.Equal("utf-16", caps["positionEncoding"]!.GetValue<string>());
        Assert.Equal(2, caps["textDocumentSync"]!["change"]!.GetValue<int>());
        Assert.Equal("pz", init["result"]!["serverInfo"]!["name"]!.GetValue<string>());
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task ExitWithoutShutdownIsExitCodeOne()
    {
        await using var client = new LspHarness();
        await client.InitializeAsync(null);
        await client.NotifyAsync("exit", new JsonObject());
        Assert.Equal(1, await client.ExitCodeAsync());
    }

    [Fact]
    public async Task RequestsBeforeInitializeAreRefusedAndUnknownMethodsAreNotFound()
    {
        await using var client = new LspHarness();
        var early = await client.RequestAsync("textDocument/hover", new JsonObject());
        Assert.Equal(-32002, early["error"]!["code"]!.GetValue<int>());
        await client.InitializeAsync(null);
        var unknown = await client.RequestAsync("workspace/nope");
        Assert.Equal(-32601, unknown["error"]!["code"]!.GetValue<int>());
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task InvalidJsonGetsAParseErrorAndTheServerKeepsServing()
    {
        await using var client = new LspHarness();
        await client.SendRawAsync("{not json");
        var error = await client.WaitAsync(m => m["error"] is not null);
        Assert.Equal(-32700, error["error"]!["code"]!.GetValue<int>());
        await client.InitializeAsync(null);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task ARequestAfterShutdownIsInvalid()
    {
        await using var client = new LspHarness();
        await client.InitializeAsync(null);
        await client.RequestAsync("shutdown");
        var late = await client.RequestAsync("shutdown");
        Assert.Equal(-32600, late["error"]!["code"]!.GetValue<int>());
        await client.NotifyAsync("exit", new JsonObject());
        Assert.Equal(0, await client.ExitCodeAsync());
    }

    [Fact]
    public async Task EveryByteTheServerWritesBelongsToAValidFrame()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        string Req(int id, string method, string p) => $"{{\"jsonrpc\":\"2.0\",\"id\":{id},\"method\":\"{method}\",\"params\":{p}}}";
        var uri = project.Uri("pipelines/a.sql");
        var open = new JsonObject
        {
            ["jsonrpc"] = "2.0", ["method"] = "textDocument/didOpen",
            ["params"] = new JsonObject { ["textDocument"] = new JsonObject { ["uri"] = uri, ["languageId"] = "sql", ["version"] = 1, ["text"] = ProjectFixture.SplitCallSql } },
        }.ToJsonString();
        var session = new[]
        {
            Req(1, "initialize", "{\"rootUri\":\"" + project.Uri("") .TrimEnd('/') + "\",\"capabilities\":{}}"),
            open,
            Req(2, "textDocument/hover", "{\"textDocument\":{\"uri\":\"" + uri + "\"},\"position\":{\"line\":0,\"character\":3}}"),
            Req(3, "workspace/unknown", "{}"),
            "{broken",
            Req(4, "shutdown", "null"),
            "{\"jsonrpc\":\"2.0\",\"method\":\"exit\"}",
        };
        var output = new MemoryStream();
        var code = await new LspServer(new MemoryStream(session.SelectMany(Frame).ToArray()), output, new StringWriter()).RunAsync();

        Assert.Equal(0, code);
        var reader = new LspFrameReader(new MemoryStream(output.ToArray()));
        var frames = 0;
        while (await reader.ReadAsync(default) is { } body)
        {
            Assert.NotNull(JsonNode.Parse(body));
            frames++;
        }

        Assert.True(frames >= 5, $"expected at least the five replies, saw {frames} frames");
    }
}
