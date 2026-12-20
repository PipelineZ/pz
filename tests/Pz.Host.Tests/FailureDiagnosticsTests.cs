using System.Text.Json;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;

namespace Pz.Host.Tests;

/// <summary>A failed run, end to end through the host: the structured diagnostic run_results.json carries (where the
/// SQL broke, what is masked), and `pz retry --run` choosing, or refusing, an older run.</summary>
[Collection("console-serialized")]
public sealed class FailureDiagnosticsTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-diagnostics-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    // Line 3 col 3 is where DuckDB puts its caret: the start of the cast that fails.
    private const string CastSql = "select\n  id,\n  cast(customer as integer) as n\nfrom {{ source('files', 'orders') }}";

    private string WriteProject(string sql, string entityExtra = "")
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        Directory.CreateDirectory(Path.Combine(dir, "data"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), """
            name: host_diagnostics_test
            version: 0.1.0
            connectors:
              - package: Pz.Connector.LocalFiles
                version: 0.1.0
            engine:
              threads: 1

            """);
        File.WriteAllText(Path.Combine(dir, "connections.yml"),
            "files:\n  connector: localfiles\n  root: data\n  entities:\n    orders:\n" + entityExtra +
            "      read:\n        path: orders.csv\n        format: csv\n");
        File.WriteAllText(Path.Combine(dir, "pipelines", "stg_orders.sql"), sql + "\n");
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\nmaterialization: table\n");
        File.WriteAllText(Path.Combine(dir, "data", "orders.csv"), "id,customer\n1,alice\n2,bob\n");
        return dir;
    }

    private static async Task<RunOutcome> RunAsync(string dir, RunRequest? request = null, List<string>? events = null)
    {
        var opened = new PzHost().Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        var lines = new StringWriter();
        var observer = events is null ? null : new RunObserver(() => new JsonRenderer(lines));
        var result = await session.RunAsync(request ?? new RunRequest { All = true }, observer, CancellationToken.None);
        events?.AddRange(lines.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries));
        Assert.True(result.Ok, string.Join("; ", result.Errors));
        return result.Value!;
    }

    private static JsonElement RunResults(string dir, string runId) =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(dir, ".pz", "runs", runId, "run_results.json"))).RootElement;

    [Fact]
    public async Task A_failed_pipeline_points_at_its_sql_line_and_names_the_value()
    {
        var dir = WriteProject(CastSql);

        var outcome = await RunAsync(dir);

        var results = RunResults(dir, outcome.RunId!);
        Assert.Equal("stg_orders", results.GetProperty("failedNode").GetString());
        var first = results.GetProperty("firstError");
        Assert.Equal("pipelines/stg_orders.sql", first.GetProperty("file").GetString());
        Assert.Equal(3, first.GetProperty("line").GetInt32());
        var start = first.GetProperty("location").GetProperty("range").GetProperty("start");
        Assert.Equal((3, 3), (start.GetProperty("line").GetInt32(), start.GetProperty("col").GetInt32()));
        Assert.Contains("'alice'", first.GetProperty("message").GetString());
        Assert.DoesNotContain("pz:", first.GetProperty("message").GetString());
        Assert.Equal(ErrorDocsUrl(first.GetProperty("code").GetString()!), first.GetProperty("docsUrl").GetString());

        var node = results.GetProperty("nodes").EnumerateArray().Single(n => n.GetProperty("name").GetString() == "stg_orders");
        var error = node.GetProperty("error");
        Assert.Equal(first.GetRawText(), error.GetProperty("diagnostic").GetRawText());
        Assert.DoesNotContain("'alice'", error.GetProperty("message").GetString());
    }

    [Fact]
    public async Task A_value_read_from_the_environment_is_masked()
    {
        const string name = "PZ_DIAG_TEST_SECRET_VALUE";
        Environment.SetEnvironmentVariable(name, "topsecretvalue");
        try
        {
            var dir = WriteProject("select cast('{{ env('" + name + "') }}' as integer) as n\nfrom {{ source('files', 'orders') }}");

            var outcome = await RunAsync(dir);

            var message = RunResults(dir, outcome.RunId!).GetProperty("firstError").GetProperty("message").GetString()!;
            Assert.DoesNotContain("topsecretvalue", message);
            Assert.Contains("***", message);
        }
        finally
        {
            Environment.SetEnvironmentVariable(name, null);
        }
    }

    [Fact]
    public async Task A_project_with_a_pii_column_keeps_every_literal_masked()
    {
        var dir = WriteProject(CastSql, "      columns:\n        - name: customer\n          pii: true\n");

        var outcome = await RunAsync(dir);

        var message = RunResults(dir, outcome.RunId!).GetProperty("firstError").GetProperty("message").GetString()!;
        Assert.DoesNotContain("alice", message);
    }

    [Fact]
    public async Task A_configured_value_in_the_sql_never_reaches_the_diagnostic_or_the_events()
    {
        // `path` is not credential-named; its value still counts as a secret, and so does the env value.
        const string name = "PZ_DIAG_TEST_HOST_TOKEN";
        Environment.SetEnvironmentVariable(name, "envhosttoken42");
        try
        {
            var dir = WriteProject(
                "select cast('orders.csv' as integer) as a, cast('{{ env('" + name + "') }}' as integer) as b\n" +
                "from {{ source('files', 'orders') }}");

            var events = new List<string>();
            var outcome = await RunAsync(dir, new RunRequest { All = true }, events);

            var results = File.ReadAllText(Path.Combine(dir, ".pz", "runs", outcome.RunId!, "run_results.json"));
            var diagnostic = RunResults(dir, outcome.RunId!).GetProperty("firstError").GetRawText();
            Assert.Contains("Could not convert", diagnostic);
            Assert.DoesNotContain("orders.csv", diagnostic);
            Assert.DoesNotContain("envhosttoken42", results);
            Assert.All(events, e => Assert.DoesNotContain("envhosttoken42", e));
            Assert.All(events.Where(e => e.Contains("errorMessage", StringComparison.Ordinal)),
                e => Assert.DoesNotContain("orders.csv", e));
        }
        finally
        {
            Environment.SetEnvironmentVariable(name, null);
        }
    }

    [Fact]
    public async Task A_source_failure_keeps_every_literal_masked()
    {
        // A read has no complete secret context, so its diagnostic keeps the legacy rule: the missing path, quoted in
        // DuckDB's message, never shows.
        var dir = WriteProject("select id from {{ source('files', 'orders') }}");
        File.Delete(Path.Combine(dir, "data", "orders.csv"));

        var events = new List<string>();
        var outcome = await RunAsync(dir, new RunRequest { All = true }, events);

        var results = RunResults(dir, outcome.RunId!);
        var source = results.GetProperty("nodes").EnumerateArray()
            .Single(n => n.GetProperty("status").GetString() == "failed");
        Assert.Equal("SourceLoad", source.GetProperty("kind").GetString());
        var diagnostic = source.GetProperty("error").GetProperty("diagnostic");
        Assert.DoesNotContain("orders.csv", diagnostic.GetProperty("message").GetString());
        Assert.Equal("connections.yml", diagnostic.GetProperty("file").GetString());
        Assert.All(events, e => Assert.DoesNotContain("orders.csv", e));
    }

    [Fact]
    public async Task Retry_run_names_an_unknown_run()
    {
        var dir = WriteProject(CastSql);
        await RunAsync(dir);

        var planned = await PlanRetryAsync(dir, "20000101T000000000Z-none");

        Assert.Equal(PzErrorCode.NoPriorRun, Assert.Single(planned.Errors).Code);
    }

    [Fact]
    public async Task Retry_run_refuses_a_run_a_newer_run_already_redid()
    {
        var dir = WriteProject(CastSql);
        var failed = await RunAsync(dir);
        File.WriteAllText(Path.Combine(dir, "data", "orders.csv"), "id,customer\n1,1\n2,2\n");
        var redone = await RunAsync(dir);
        Assert.Equal(RunExit.Succeeded, redone.Exit);

        var planned = await PlanRetryAsync(dir, failed.RunId!);

        Assert.Equal(PzErrorCode.RetryRunSuperseded, Assert.Single(planned.Errors).Code);
    }

    [Fact]
    public async Task Retry_run_takes_an_older_run_no_newer_run_redid()
    {
        var dir = WriteProject(CastSql);
        var older = await RunAsync(dir);
        await RunAsync(dir);

        var planned = await PlanRetryAsync(dir, older.RunId!);

        Assert.True(planned.Ok, string.Join("; ", planned.Errors));
        Assert.Equal(older.RunId, planned.Value!.Plan!.Prior.RunId);
        Assert.Contains(planned.Value.ChangedNodeNotices, n => n.Contains("not the newest run", StringComparison.Ordinal));
    }

    private static async Task<HostResult<RetryPlanResult>> PlanRetryAsync(string dir, string runId)
    {
        var opened = new PzHost().Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        return await session.PlanRetryAsync(new RetryOptions(FullRefresh: false, RunId: runId), CancellationToken.None);
    }

    private static string ErrorDocsUrl(string code) => Pz.Contracts.ErrorDocs.UrlFor(code);
}
