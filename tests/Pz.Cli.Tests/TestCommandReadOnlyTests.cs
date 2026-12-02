using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`pz test` changes nothing outside its own run: no schema baseline is seeded or reseeded, no watermark
/// or sync token advances, no earlier run is swept, and its run results say it was a test so `pz retry` looks
/// past it. Each fact writes a small localfiles project (a csv source read by one pipeline with a check, no sink)
/// so the state files it compares are real ones. Joins "console-and-env-serialized" (see RestoreCommandTests.cs)
/// because `pz retry` and `pz runs` write to the process-global Console.</summary>
[Collection("console-and-env-serialized")]
public sealed class TestCommandReadOnlyTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-test-read-only-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public void Test_under_drift_warn_with_no_baseline_records_none()
    {
        WriteProject(projectExtra: "on_source_drift: warn\n");

        Assert.Equal(ExitCodes.Ok, Invoke("test"));

        Assert.False(File.Exists(Path.Combine(_work, ".pz", "state", "schemas.json")));
    }

    [Fact]
    public void Test_under_drift_fail_fails_on_drift_and_leaves_the_baseline_as_it_was()
    {
        WriteProject(projectExtra: "on_source_drift: fail\n");
        Assert.Equal(ExitCodes.Ok, Invoke("run"));
        var schemasPath = Path.Combine(_work, ".pz", "state", "schemas.json");
        var seeded = File.ReadAllBytes(schemasPath);

        // amount stops being numeric: real drift against the accepted baseline.
        WriteOrders("id,customer,amount\n1,alice,N/A\n2,bob,N/A\n");

        Assert.Equal(ExitCodes.NodeFailures, Invoke("test"));

        var source = Nodes(LatestRunResults()).Single(n => n.GetProperty("kind").GetString() == "SourceLoad");
        Assert.Equal("failed", source.GetProperty("status").GetString());
        Assert.Equal("PZ0331", source.GetProperty("error").GetProperty("code").GetString());
        Assert.Equal(seeded, File.ReadAllBytes(schemasPath));
    }

    [Fact]
    public void Test_leaves_watermark_and_sync_state_byte_identical()
    {
        // An incremental dataset with no sink downstream: a run advances its watermark on the source's success
        // alone, which is exactly what a test must not do.
        WriteProject(incremental: true);
        Assert.Equal(ExitCodes.Ok, Invoke("run"));
        var before = StateFiles();
        Assert.Contains("watermarks.json", before.Keys);

        WriteOrders("id,customer,amount\n1,alice,10\n2,bob,20\n3,carol,30\n4,dave,40\n");

        Assert.Equal(ExitCodes.Ok, Invoke("test"));

        var after = StateFiles();
        Assert.Equal(before.Keys.Order(), after.Keys.Order());
        foreach (var (name, bytes) in before)
        {
            Assert.Equal(bytes, after[name]);
        }
    }

    [Fact]
    public void Test_sweeps_no_earlier_run()
    {
        WriteProject(projectExtra: "retention:\n  keep_last: 1\n");
        Assert.Equal(ExitCodes.Ok, Invoke("run"));
        var runDir = Assert.Single(Directory.GetDirectories(Path.Combine(_work, ".pz", "runs")));
        var staging = Path.Combine(runDir, "staging.duckdb");
        Assert.True(File.Exists(staging));

        Assert.Equal(ExitCodes.Ok, Invoke("test"));

        Assert.True(File.Exists(staging), "a test must not sweep an earlier run's staging database");
    }

    [Fact]
    public void Test_leaves_plan_json_as_the_last_run_wrote_it()
    {
        WriteProject();
        var planPath = Path.Combine(_work, ".pz", "target", "plan.json");

        Assert.Equal(ExitCodes.Ok, Invoke("test"));
        Assert.False(File.Exists(planPath), "a test must not write plan.json");

        Assert.Equal(ExitCodes.Ok, Invoke("run"));
        var planned = File.ReadAllBytes(planPath);
        File.SetLastWriteTimeUtc(planPath, new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc));

        Assert.Equal(ExitCodes.Ok, Invoke("test"));

        Assert.Equal(planned, File.ReadAllBytes(planPath));
        Assert.Equal(new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc), File.GetLastWriteTimeUtc(planPath));
    }

    [Fact]
    public void Test_results_say_test_and_run_results_carry_no_command()
    {
        WriteProject();
        Assert.Equal(ExitCodes.Ok, Invoke("run"));
        Assert.False(LatestRunResults().RootElement.TryGetProperty("command", out _));

        Assert.Equal(ExitCodes.Ok, Invoke("test"));
        Assert.Equal("test", LatestRunResults().RootElement.GetProperty("command").GetString());

        var stdout = CaptureOut(() => Invoke("runs", "--json"));
        var commands = stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => JsonDocument.Parse(line).RootElement.GetProperty("command").GetString())
            .ToList();
        Assert.Equal(["test", "run"], commands);
    }

    [Fact]
    public void Retry_after_a_failed_run_then_a_test_retries_the_failed_run()
    {
        WriteProject();
        WriteOrders("id,customer,amount\n1,alice,10\n1,bob,20\n"); // duplicate id: the unique check fails
        Assert.Equal(ExitCodes.NodeFailures, Invoke("run"));
        var failedRun = Path.GetFileName(Assert.Single(Directory.GetDirectories(Path.Combine(_work, ".pz", "runs"))));

        WriteOrders("id,customer,amount\n1,alice,10\n2,bob,20\n");
        Assert.Equal(ExitCodes.Ok, Invoke("test"));

        // The newest results are the passing test's: a retry that read them would answer "nothing to retry" and
        // start no run. Retrying the failed run reuses its staged source (the duplicate rows), so the check fails
        // again: what matters here is which run it retried.
        var stdout = CaptureOut(() => Invoke("retry"), out var exit);

        Assert.DoesNotContain("nothing to retry", stdout);
        Assert.Equal(ExitCodes.NodeFailures, exit);
        Assert.Equal(3, Directory.GetDirectories(Path.Combine(_work, ".pz", "runs")).Length);
        var retried = LatestRunResults();
        Assert.False(retried.RootElement.TryGetProperty("command", out _));
        Assert.NotEqual(failedRun, retried.RootElement.GetProperty("runId").GetString());
        var source = Nodes(retried).Single(n => n.GetProperty("kind").GetString() == "SourceLoad");
        Assert.Equal("reused", source.GetProperty("provenance").GetString());
        var check = Nodes(retried).Single(n => n.GetProperty("kind").GetString() == "Check");
        Assert.Equal("failed", check.GetProperty("status").GetString());
    }

    // ---- project + helpers ----

    private void WriteProject(string projectExtra = "", bool incremental = false)
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), """
            name: read_only_test
            version: 0.1.0
            connectors:
              - package: Pz.Connector.LocalFiles
                version: 0.1.0
            engine:
              threads: 1

            """ + projectExtra);

        // A contract-less read is what the drift gate watches; the incremental read needs a typed cursor.
        var read = incremental
            ? "        columns:\n          id: bigint\n          customer: varchar\n          amount: double\n" +
              "        sync:\n          mode: incremental\n          cursor: id\n"
            : "";
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "files:\n  connector: localfiles\n  root: data\n  entities:\n    orders:\n      read:\n" +
            "        path: orders.csv\n        format: csv\n" + read);

        File.WriteAllText(Path.Combine(_work, "pipelines", "stg_orders.sql"),
            "select id, customer, amount from {{ source('files', 'orders') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_orders.yml"), """
            pipeline: stg_orders
            materialization: table
            checks:
              - unique: [id]

            """);

        WriteOrders("id,customer,amount\n1,alice,10\n2,bob,20\n");
    }

    private void WriteOrders(string csv)
    {
        Directory.CreateDirectory(Path.Combine(_work, "data"));
        File.WriteAllText(Path.Combine(_work, "data", "orders.csv"), csv);
    }

    private int Invoke(params string[] verb) => CliApp.Build().Parse([.. verb, "--project", _work]).Invoke();

    private Dictionary<string, byte[]> StateFiles()
    {
        var dir = Path.Combine(_work, ".pz", "state");
        return Directory.Exists(dir)
            ? Directory.GetFiles(dir).ToDictionary(f => Path.GetFileName(f), File.ReadAllBytes)
            : [];
    }

    private JsonDocument LatestRunResults()
    {
        var runDir = Directory.GetDirectories(Path.Combine(_work, ".pz", "runs")).OrderDescending(StringComparer.Ordinal).First();
        return JsonDocument.Parse(File.ReadAllBytes(Path.Combine(runDir, "run_results.json")));
    }

    private static IEnumerable<JsonElement> Nodes(JsonDocument results) =>
        results.RootElement.GetProperty("nodes").EnumerateArray();

    private static string CaptureOut(Func<int> action) => CaptureOut(action, out _);

    private static string CaptureOut(Func<int> action, out int exit)
    {
        var stdout = new StringWriter();
        var original = Console.Out;
        Console.SetOut(stdout);
        try
        {
            exit = action();
        }
        finally
        {
            Console.SetOut(original);
        }

        return stdout.ToString();
    }
}
