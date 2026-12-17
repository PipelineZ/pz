using System.Text.Json;
using Pz.Cli;
using Pz.TestSupport;

namespace Pz.EndToEnd.Tests;

/// <summary>A failed node carries <c>class</c>/<c>fingerprint</c> in <c>run_results.json</c> and
/// <c>errorClass</c>/<c>errorFingerprint</c> on its NDJSON <c>node_completed</c> event, the same values in
/// both; a successful node carries neither. The failure is a real one: branch A's sink directory is made
/// unwritable.</summary>
[Collection("console-redirection")]
public sealed class FailureClassEndToEndTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-e2e-failclass-tests", Guid.NewGuid().ToString("N"));
    private IDisposable? _block;

    public FailureClassEndToEndTests() =>
        CopyTree(Path.Combine(AppContext.BaseDirectory, "Fixtures", "retry-two-branches"), _work);

    public void Dispose()
    {
        _block?.Dispose();
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public void Failed_node_carries_class_and_fingerprint_in_run_results_and_ndjson_and_a_success_carries_neither()
    {
        var outADir = Path.Combine(_work, "out_a");
        Directory.CreateDirectory(outADir);
        _block = FileSystemBlocks.DenyCreatingChildren(outADir);

        var stdout = new StringWriter();
        var originalOut = Console.Out;
        Console.SetOut(stdout);
        int exit;
        try
        {
            exit = CliApp.Build().Parse(["run", "--all", "--project", _work, "--log-format", "json"]).Invoke();
        }
        finally
        {
            Console.SetOut(originalOut);
        }

        Assert.Equal(ExitCodes.NodeFailures, exit);

        var runDir = Directory.EnumerateDirectories(Path.Combine(_work, ".pz", "runs")).Single();
        using var results = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(runDir, "run_results.json")));
        var nodes = results.RootElement.GetProperty("nodes").EnumerateArray().ToList();

        var failed = nodes.Single(n => n.GetProperty("name").GetString() == "lake.totals_a");
        var error = failed.GetProperty("error");
        var errorClass = error.GetProperty("class").GetString()!;
        var fingerprint = error.GetProperty("fingerprint").GetString()!;
        Assert.False(string.IsNullOrEmpty(errorClass));
        Assert.Matches("^fp1:[0-9a-f]{16}$", fingerprint);

        foreach (var ok in nodes.Where(n => n.GetProperty("status").GetString() == "success"))
        {
            Assert.Equal(JsonValueKind.Null, ok.GetProperty("error").ValueKind);
        }

        var events = stdout.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(l => JsonDocument.Parse(l.TrimEnd('\r')).RootElement)
            .Where(e => e.GetProperty("event").GetString() == "node_completed")
            .ToList();
        Assert.Equal(6, events.Count);

        var failedEvent = events.Single(e => e.GetProperty("status").GetString() == "failed");
        Assert.Equal(errorClass, failedEvent.GetProperty("errorClass").GetString());
        Assert.Equal(fingerprint, failedEvent.GetProperty("errorFingerprint").GetString());

        foreach (var ok in events.Where(e => e.GetProperty("status").GetString() == "success"))
        {
            Assert.False(ok.TryGetProperty("errorClass", out _));
            Assert.False(ok.TryGetProperty("errorFingerprint", out _));
        }
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var dest = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
            File.Copy(file, dest, overwrite: true);
        }
    }
}
