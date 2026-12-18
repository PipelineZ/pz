using System.Text.Json;
using Pz.Cli;

namespace Pz.EndToEnd.Tests;

/// <summary>End-to-end: a node that opts in to profiling gets a <c>profile</c> in <c>run_results.json</c> computed from its
/// staged table, a column marked <c>redact: true</c> leaks no cell value into it, a project that does not opt in is
/// unchanged, and <c>pz profile</c> reads the result back. Joins "console-redirection" because <c>pz profile</c> writes to
/// the process-global console.</summary>
[Collection("console-redirection")]
public sealed class ProfileRunTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-e2e-tests", Guid.NewGuid().ToString("N"));

    public ProfileRunTests() => CopyTree(Path.Combine(AppContext.BaseDirectory, "Fixtures", "csv-to-parquet"), _work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private void Declare(string profileLine, bool redactCustomer)
    {
        var connections = Path.Combine(_work, "connections.yml");
        var text = File.ReadAllText(connections).Replace("        format: csv\n", $"        format: csv\n{profileLine}", StringComparison.Ordinal);
        if (redactCustomer)
        {
            text = text.Replace("          customer: varchar", "          customer: { type: varchar, redact: true }", StringComparison.Ordinal);
        }

        File.WriteAllText(connections, text);
    }

    private JsonElement[] Nodes()
    {
        var runDir = Directory.EnumerateDirectories(Path.Combine(_work, ".pz", "runs")).Single();
        var document = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(runDir, "run_results.json")));
        return [.. document.RootElement.GetProperty("nodes").EnumerateArray()];
    }

    private static JsonElement Of(JsonElement[] nodes, string kind) => nodes.Single(n => n.GetProperty("kind").GetString() == kind);

    [Fact]
    public void A_project_that_does_not_opt_in_writes_no_profile()
    {
        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["run", "--project", _work]).Invoke());

        Assert.All(Nodes(), n => Assert.False(n.TryGetProperty("profile", out _)));
    }

    [Fact]
    public void A_full_profile_is_recorded_and_withholds_the_redacted_columns_values()
    {
        Declare("        profile: full\n", redactCustomer: true);

        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["run", "--project", _work]).Invoke());

        var nodes = Nodes();
        var source = Of(nodes, "SourceLoad");
        var profile = source.GetProperty("profile");
        Assert.Equal("computed", profile.GetProperty("status").GetString());
        Assert.Equal("full", profile.GetProperty("mode").GetString());
        Assert.Equal(12, profile.GetProperty("rowCount").GetInt64());

        var columns = profile.GetProperty("columns").EnumerateArray().ToDictionary(c => c.GetProperty("name").GetString()!);
        // The staged table holds the columns the pipeline reads (projection pushdown), in the order DuckDB lists them.
        Assert.Equal(["amount", "customer"], columns.Keys);
        Assert.Equal(5.0, double.Parse(columns["amount"].GetProperty("min").GetString()!, System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(85.25, double.Parse(columns["amount"].GetProperty("max").GetString()!, System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(3, columns["customer"].GetProperty("approxDistinct").GetInt64());
        Assert.Equal("redacted", columns["customer"].GetProperty("withheld").GetString());
        Assert.False(columns["customer"].TryGetProperty("topK", out _));

        var text = source.GetRawText();
        Assert.DoesNotContain("alice", text, StringComparison.Ordinal);
        Assert.DoesNotContain("bob", text, StringComparison.Ordinal);
        Assert.DoesNotContain("carol", text, StringComparison.Ordinal);

        // Nodes that did not opt in carry nothing.
        Assert.False(Of(nodes, "Pipeline").TryGetProperty("profile", out _));
        Assert.False(Of(nodes, "SinkWrite").TryGetProperty("profile", out _));
    }

    [Fact]
    public void A_project_default_profiles_every_table_node_and_the_environment_switch_turns_it_off()
    {
        File.AppendAllText(Path.Combine(_work, "project.yml"), "profile:\n  default: basic\n");

        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["run", "--project", _work]).Invoke());

        var nodes = Nodes();
        Assert.Equal("basic", Of(nodes, "SourceLoad").GetProperty("profile").GetProperty("mode").GetString());
        Assert.Equal(3, Of(nodes, "Pipeline").GetProperty("profile").GetProperty("rowCount").GetInt64());
        Assert.False(Of(nodes, "SinkWrite").TryGetProperty("profile", out _));
    }

    [Fact]
    public void Pz_profile_prints_the_recorded_profile_as_json_and_as_a_table()
    {
        Declare("        profile: full\n", redactCustomer: false);
        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["run", "--project", _work]).Invoke());
        var node = Of(Nodes(), "SourceLoad").GetProperty("name").GetString()!;

        var json = Capture(["profile", "latest", $"{node}.amount", "--json", "--project", _work], out var exit);
        Assert.Equal(ExitCodes.Ok, exit);
        using var document = JsonDocument.Parse(json);
        Assert.Equal("amount", document.RootElement.GetProperty("column").GetString());
        Assert.Equal(12, document.RootElement.GetProperty("profile").GetProperty("rowCount").GetInt64());
        Assert.Single(document.RootElement.GetProperty("profile").GetProperty("columns").EnumerateArray());

        var table = Capture(["profile", "latest", node, "--project", _work], out exit);
        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("full profile, computed, 12 rows", table, StringComparison.Ordinal);
        Assert.Contains("customer", table, StringComparison.Ordinal);

        // --recompute reads the run's retained staging.
        var recomputed = Capture(["profile", "latest", node, "--recompute", "--json", "--project", _work], out exit);
        Assert.Equal(ExitCodes.Ok, exit);
        using var again = JsonDocument.Parse(recomputed);
        Assert.True(again.RootElement.GetProperty("recomputed").GetBoolean());
    }

    [Fact]
    public void Pz_profile_of_a_node_that_did_not_opt_in_is_PZ0370()
    {
        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["run", "--project", _work]).Invoke());
        var node = Of(Nodes(), "SourceLoad").GetProperty("name").GetString()!;

        var output = Capture(["profile", "latest", node, "--json", "--project", _work], out var exit);

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Contains("PZ0370", output, StringComparison.Ordinal);
    }

    private static string Capture(string[] args, out int exit)
    {
        var originalOut = Console.Out;
        var originalError = Console.Error;
        using var stdout = new StringWriter();
        Console.SetOut(stdout);
        Console.SetError(TextWriter.Null);
        try
        {
            exit = CliApp.Build().Parse(args).Invoke();
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalError);
        }

        return stdout.ToString();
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
