using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`--json` on validate, compile, plan, ls, connectors and `state show`: stdout is exactly one
/// line, the MCP envelope; the exit code is what text mode returns. Joins "console-and-env-serialized"
/// because it redirects Console.Out/Error and sets process-global environment variables.</summary>
[Collection("console-and-env-serialized")]
public sealed class JsonOutputTests : IDisposable
{
    private readonly string _work =
        Path.Combine(Path.GetTempPath(), "pz-json-tests", Guid.NewGuid().ToString("N"));

    private readonly string _empty =
        Path.Combine(Path.GetTempPath(), "pz-json-tests", Guid.NewGuid().ToString("N"));

    public JsonOutputTests()
    {
        Environment.SetEnvironmentVariable("DATA_DIR", "/tmp/pz-data");
        Environment.SetEnvironmentVariable("OUT_DIR", "/tmp/pz-out");
        CopyTree(Path.Combine(AppContext.BaseDirectory, "Fixtures", "hello-pz"), _work);
        Directory.CreateDirectory(_empty);
    }

    public void Dispose()
    {
        foreach (var dir in new[] { _work, _empty })
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    [Fact]
    public void Compile_json_is_the_pz_compile_envelope_and_still_writes_the_manifest()
    {
        var (exit, root) = Run("compile", "--project", _work, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.True(root.GetProperty("ok").GetBoolean());
        var nodes = root.GetProperty("result").GetProperty("nodes");
        Assert.True(nodes.GetArrayLength() > 0);
        Assert.True(nodes[0].TryGetProperty("dependsOn", out _));
        Assert.False(nodes[0].TryGetProperty("tags", out _));
        Assert.True(root.GetProperty("result").TryGetProperty("warnings", out _));
        Assert.True(File.Exists(Path.Combine(_work, ".pz", "target", "manifest.json")));
    }

    [Fact]
    public void Compile_json_failure_is_an_ok_false_envelope_with_exit_two()
    {
        var (exit, root) = Run("compile", "--project", _empty, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        AssertErrorEnvelope(root);
    }

    [Fact]
    public void Ls_json_lists_nodes_topologically_with_tags_and_file()
    {
        var (exit, root) = Run("ls", "--project", _work, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        var nodes = root.GetProperty("result").GetProperty("nodes").EnumerateArray().ToArray();
        Assert.Equal("SourceLoad", nodes[0].GetProperty("kind").GetString());
        var ids = new HashSet<string>();
        foreach (var node in nodes)
        {
            Assert.Equal(JsonValueKind.Array, node.GetProperty("tags").ValueKind);
            foreach (var dep in node.GetProperty("dependsOn").EnumerateArray())
            {
                Assert.Contains(dep.GetString()!, ids);
            }

            ids.Add(node.GetProperty("id").GetString()!);
        }

        var pipeline = nodes.First(n => n.GetProperty("name").GetString() == "orders_enriched");
        Assert.EndsWith(".sql", pipeline.GetProperty("file").GetString());
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz")));
    }

    [Fact]
    public void Ls_json_honors_select_and_reports_failure()
    {
        var (_, root) = Run("ls", "--project", _work, "--select", "orders_enriched", "--json");
        Assert.Single(root.GetProperty("result").GetProperty("nodes").EnumerateArray());

        var (exit, failure) = Run("ls", "--project", _empty, "--json");
        Assert.Equal(ExitCodes.ConfigError, exit);
        AssertErrorEnvelope(failure);
    }

    [Fact]
    public void Validate_json_success_reports_counts()
    {
        var (exit, root) = Run("validate", "--project", _work, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        var result = root.GetProperty("result");
        Assert.True(result.GetProperty("pipelines").GetInt32() > 0);
        Assert.True(result.GetProperty("connections_checked").GetInt32() > 0);
        Assert.Equal(JsonValueKind.Array, result.GetProperty("undeclared_datasets").ValueKind);
        Assert.Equal(JsonValueKind.Array, result.GetProperty("notices").ValueKind);
        Assert.Equal(JsonValueKind.Array, result.GetProperty("warnings").ValueKind);
    }

    [Fact]
    public void Validate_json_failure_carries_every_error_and_exits_two()
    {
        File.WriteAllText(Path.Combine(_work, "pipelines", "orders_enriched.sql"), "select * from nope");

        var (exit, root) = Run("validate", "--project", _work, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        AssertErrorEnvelope(root);
    }

    [Fact]
    public void Plan_json_is_the_pz_plan_envelope_and_still_writes_plan_json()
    {
        var (exit, root) = Run("plan", "--project", _work, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        var result = root.GetProperty("result");
        var first = result.GetProperty("nodes")[0];
        Assert.False(string.IsNullOrEmpty(first.GetProperty("strategy").GetString()));
        Assert.True(result.GetProperty("memory_budget_bytes").GetInt64() > 0);
        Assert.True(File.Exists(Path.Combine(_work, ".pz", "target", "plan.json")));
    }

    [Fact]
    public void Plan_json_failure_keeps_the_text_exit_code()
    {
        var (exit, root) = Run("plan", "--project", _empty, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        AssertErrorEnvelope(root);
    }

    [Fact]
    public void Connectors_json_lists_builtins_with_tiers_and_capabilities()
    {
        var (exit, root) = Run("connectors", "--project", _work, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        var connectors = root.GetProperty("result").GetProperty("connectors").EnumerateArray().ToArray();
        var localfiles = connectors.Single(c => c.GetProperty("name").GetString() == "localfiles");
        Assert.True(localfiles.GetProperty("builtin").GetBoolean());
        Assert.Equal("pz (builtin)", localfiles.GetProperty("package").GetString());
        Assert.Equal(JsonValueKind.Null, localfiles.GetProperty("sdk").ValueKind);
        Assert.Equal("native+universal", localfiles.GetProperty("tiers").GetProperty("source").GetString());
        Assert.Equal("native+universal", localfiles.GetProperty("tiers").GetProperty("sink").GetString());
        Assert.Contains(localfiles.GetProperty("capabilities").EnumerateArray(), c => c.GetString() == "NativeScan");
        var s3 = connectors.Single(c => c.GetProperty("name").GetString() == "s3");
        Assert.Equal("native-only", s3.GetProperty("tiers").GetProperty("sink").GetString());
    }

    [Fact]
    public void Connectors_json_failure_is_an_error_envelope()
    {
        var (exit, root) = Run("connectors", "--project", _empty, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        AssertErrorEnvelope(root);
    }

    [Fact]
    public void State_show_json_reports_watermarks_and_filters_by_key()
    {
        var stateDir = Path.Combine(_work, ".pz", "state");
        Directory.CreateDirectory(stateDir);
        File.WriteAllText(Path.Combine(stateDir, "watermarks.json"),
            """{"version":1,"watermarks":{"erp.orders":{"cursor":"updated_at","type":"timestamp","value":"2026-01-01T00:00:00Z","runId":"r1"},"erp.items":{"cursor":"id","type":"bigint","value":"5","runId":"r1"}}}""");

        var (exit, root) = Run("state", "show", "--project", _work, "--json");
        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Equal(2, root.GetProperty("result").GetProperty("watermarks").GetProperty("entries").GetArrayLength());

        var (keyedExit, keyed) = Run("state", "show", "erp.orders", "--project", _work, "--json");
        Assert.Equal(ExitCodes.Ok, keyedExit);
        var entries = keyed.GetProperty("result").GetProperty("watermarks").GetProperty("entries");
        Assert.Equal("erp.orders", Assert.Single(entries.EnumerateArray()).GetProperty("key").GetString());

        var (missingExit, missing) = Run("state", "show", "nope.nope", "--project", _work, "--json");
        Assert.Equal(ExitCodes.ConfigError, missingExit);
        AssertErrorEnvelope(missing);
    }

    [Fact]
    public void State_show_json_exits_one_on_a_corrupt_file_and_two_outside_a_project()
    {
        var stateDir = Path.Combine(_work, ".pz", "state");
        Directory.CreateDirectory(stateDir);
        File.WriteAllText(Path.Combine(stateDir, "watermarks.json"), "{ not json");

        var (exit, root) = Run("state", "show", "--project", _work, "--json");
        Assert.Equal(ExitCodes.NodeFailures, exit);
        Assert.True(root.GetProperty("result").GetProperty("watermarks").GetProperty("corrupt").GetBoolean());

        var (missingExit, missing) = Run("state", "show", "--project", _empty, "--json");
        Assert.Equal(ExitCodes.ConfigError, missingExit);
        AssertErrorEnvelope(missing);
    }

    [Theory]
    [InlineData("PZ0214")]
    [InlineData("pz0214")]
    [InlineData("0214")]
    public void Explain_json_returns_the_catalog_entry_for_any_spelling_of_a_code(string input)
    {
        var (exit, root) = Run("explain", input, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        var result = root.GetProperty("result");
        Assert.Equal("PZ0214", result.GetProperty("code").GetString());
        Assert.Equal("semantic", result.GetProperty("area").GetString());
        Assert.False(string.IsNullOrWhiteSpace(result.GetProperty("name").GetString()));
        Assert.False(string.IsNullOrWhiteSpace(result.GetProperty("description").GetString()));
    }

    [Fact]
    public void Explain_all_json_dumps_the_catalog_and_an_unknown_code_exits_two_with_a_suggestion()
    {
        var (exit, root) = Run("explain", "--all", "--json");
        Assert.Equal(ExitCodes.Ok, exit);
        Assert.True(root.GetProperty("result").GetProperty("codes").GetArrayLength() > 100);

        var (badExit, bad) = Run("explain", "PZ0215x", "--json");
        Assert.Equal(ExitCodes.ConfigError, badExit);
        AssertErrorEnvelope(bad);

        var (nearExit, near) = Run("explain", "PZ0100", "--json");
        Assert.Equal(ExitCodes.ConfigError, nearExit);
        Assert.Contains("did you mean PZ0101", near.GetProperty("errors")[0].GetProperty("next_step").GetString());
    }

    private static void AssertErrorEnvelope(JsonElement root)
    {
        Assert.False(root.GetProperty("ok").GetBoolean());
        var errors = root.GetProperty("errors");
        Assert.True(errors.GetArrayLength() > 0);
        Assert.StartsWith("PZ", errors[0].GetProperty("code").GetString());
        Assert.False(string.IsNullOrEmpty(errors[0].GetProperty("next_step").GetString()));
    }

    /// <summary>Runs the CLI and asserts stdout holds exactly one JSON line: the envelope.</summary>
    private static (int Exit, JsonElement Root) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        int exit;
        try { exit = CliApp.Build().Parse(args).Invoke(); }
        finally { Console.SetOut(originalOut); Console.SetError(originalErr); }

        var lines = stdout.ToString().ReplaceLineEndings("\n").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        var line = Assert.Single(lines);
        using var doc = JsonDocument.Parse(line);
        return (exit, doc.RootElement.Clone());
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
