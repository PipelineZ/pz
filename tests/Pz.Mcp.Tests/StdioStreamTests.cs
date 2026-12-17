using System.Diagnostics;
using System.Text.Json;

namespace Pz.Mcp.Tests;

/// <summary>`pz mcp` as a real process: stdout belongs to the protocol, and nothing a tool reaches writes to it
/// any more (the server used to park <c>Console.Out</c> onto stderr to make that true). Every stdout line must be
/// one JSON-RPC frame, whatever the tools do: scaffold, preview fresh, run.</summary>
public class StdioStreamTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(3);

    private static (string File, string[] Args) Command(string projectDir, params string[] flags)
    {
        var cli = Path.Combine(AppContext.BaseDirectory, "Pz.Cli.dll");
        return ("dotnet", [cli, "mcp", "--project", projectDir, .. flags]);
    }

    private static string Request(int id, string method, string paramsJson) =>
        $$"""{"jsonrpc":"2.0","id":{{id}},"method":"{{method}}","params":{{paramsJson}}}""";

    private static string ToolCall(int id, string tool, string argumentsJson) =>
        Request(id, "tools/call", $$"""{"name":"{{tool}}","arguments":{{argumentsJson}}}""");

    private const string Initialize =
        """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"stdio-test","version":"1"}}}""";

    private const string Initialized = """{"jsonrpc":"2.0","method":"notifications/initialized"}""";

    /// <summary>Starts the server, sends <paramref name="calls"/> after the handshake (ids 2..), waits for one
    /// response per call, shuts it down, and returns every stdout line and the whole stderr text.</summary>
    private static async Task<(List<string> Stdout, string Stderr)> Exchange(
        string projectDir, string[] flags, params string[] calls)
    {
        var (file, args) = Command(projectDir, flags);
        var start = new ProcessStartInfo(file)
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (var arg in args)
        {
            start.ArgumentList.Add(arg);
        }

        using var process = Process.Start(start)!;
        using var cts = new CancellationTokenSource(Limit);
        var stderr = process.StandardError.ReadToEndAsync(cts.Token);
        try
        {
            await process.StandardInput.WriteLineAsync(Initialize.AsMemory(), cts.Token);
            await process.StandardInput.WriteLineAsync(Initialized.AsMemory(), cts.Token);
            foreach (var call in calls)
            {
                await process.StandardInput.WriteLineAsync(call.AsMemory(), cts.Token);
            }

            await process.StandardInput.FlushAsync(cts.Token);

            var lines = new List<string>();
            var answered = new HashSet<int>();
            while (answered.Count < calls.Length + 1 &&
                   await process.StandardOutput.ReadLineAsync(cts.Token) is { } line)
            {
                lines.Add(line);
                using var frame = JsonDocument.Parse(line);
                if (frame.RootElement.TryGetProperty("id", out var id) && id.ValueKind == JsonValueKind.Number &&
                    frame.RootElement.TryGetProperty("result", out _))
                {
                    answered.Add(id.GetInt32());
                }
            }

            process.StandardInput.Close();
            await process.WaitForExitAsync(cts.Token);

            // Whatever the server printed while shutting down is part of the stream too.
            while (await process.StandardOutput.ReadLineAsync(cts.Token) is { } rest)
            {
                lines.Add(rest);
            }

            return (lines, await stderr);
        }
        finally
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }
        }
    }

    private static void AssertOnlyFrames(IEnumerable<string> stdout)
    {
        foreach (var line in stdout)
        {
            using var frame = JsonDocument.Parse(line);
            Assert.Equal(JsonValueKind.Object, frame.RootElement.ValueKind);
            Assert.Equal("2.0", frame.RootElement.GetProperty("jsonrpc").GetString());
        }
    }

    private static JsonElement ToolEnvelope(IEnumerable<string> stdout, int id)
    {
        foreach (var line in stdout)
        {
            using var frame = JsonDocument.Parse(line);
            if (frame.RootElement.TryGetProperty("id", out var found) && found.ValueKind == JsonValueKind.Number &&
                found.GetInt32() == id)
            {
                var text = frame.RootElement.GetProperty("result").GetProperty("content")[0].GetProperty("text").GetString()!;
                return JsonDocument.Parse(text).RootElement.Clone();
            }
        }

        throw new Xunit.Sdk.XunitException($"no response with id {id}");
    }

    [Fact]
    public async Task Run_and_fresh_preview_leave_stdout_to_the_protocol()
    {
        using var p = new TempProject();

        var (stdout, _) = await Exchange(p.Dir, ["--allow-run", "--allow-data"],
            ToolCall(2, "pz_run", """{"all":true}"""),
            ToolCall(3, "pz_preview", """{"node":"stg_orders","fresh":true,"limit":2}"""));

        AssertOnlyFrames(stdout);
        Assert.True(ToolEnvelope(stdout, 2).GetProperty("ok").GetBoolean());
        var preview = ToolEnvelope(stdout, 3);
        Assert.True(preview.GetProperty("ok").GetBoolean());
        Assert.Equal("fresh", preview.GetProperty("result").GetProperty("mode").GetString());
    }

    [Fact]
    public async Task Init_leaves_stdout_to_the_protocol_and_says_what_it_scaffolded_on_stderr()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-mcp-stdio-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var (stdout, stderr) = await Exchange(dir, [], ToolCall(2, "pz_init_project", """{"template":"minimal"}"""));

            AssertOnlyFrames(stdout);
            Assert.True(ToolEnvelope(stdout, 2).GetProperty("ok").GetBoolean());
            var lines = stderr.Split(["\r\n", "\n"], StringSplitOptions.None);
            Assert.Contains(lines, l => l.StartsWith("scaffolded a new pz project '", StringComparison.Ordinal));
            Assert.Contains(lines, l => l == "next steps:");
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }
}
