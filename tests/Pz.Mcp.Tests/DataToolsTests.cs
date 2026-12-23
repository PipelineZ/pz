using System.Text.Json;
using Pz.Core.Validation;
using Pz.Mcp;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>pz_preview / pz_staging_query / pz_runs, over the real wiring (a plain <c>PzHost</c>) and a
/// real finished run of <see cref="TempProject"/> -- no docker, no network.</summary>
public class DataToolsTests
{
    private static Pz.Host.PzHost Services() => new();

    private static async Task<string> RunProjectAsync(TempProject p)
    {
        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, Services(), CancellationToken.None));
        Assert.Equal("success", doc.RootElement.GetProperty("result").GetProperty("status").GetString());
        return doc.RootElement.GetProperty("result").GetProperty("run_id").GetString()!;
    }

    private static Task<string> Preview(
        TempProject p, string node, string? runId = null, bool fresh = false, int? limit = null, int? slice = null,
        string? vars = null) =>
        DataTools.PreviewAsync(p.Dir, node, runId, fresh, limit, slice, vars, Services(), CancellationToken.None);

    private static Task<string> Query(TempProject p, string sql, string? runId = null, int? limit = null) =>
        DataTools.StagingQueryAsync(p.Dir, sql, runId, limit, Services(), CancellationToken.None);

    private static JsonElement SingleError(string json, string code)
    {
        var root = JsonDocument.Parse(json).RootElement;
        Assert.False(root.GetProperty("ok").GetBoolean());
        var errors = root.GetProperty("errors");
        Assert.Equal(1, errors.GetArrayLength());
        Assert.Equal(code, errors[0].GetProperty("code").GetString());
        Assert.False(string.IsNullOrWhiteSpace(errors[0].GetProperty("next_step").GetString()));
        return errors[0];
    }

    [Fact]
    public async Task Preview_reads_the_latest_run_and_writes_the_exact_envelope()
    {
        using var p = new TempProject();
        var runId = await RunProjectAsync(p);

        var json = await Preview(p, "stg_orders");

        Assert.Equal(
            "{\"ok\":true,\"result\":{\"node\":\"stg_orders\",\"mode\":\"run\",\"run_id\":\"" + runId + "\"," +
            "\"columns\":[{\"name\":\"id\",\"type\":\"BIGINT\",\"redacted\":false}," +
            "{\"name\":\"amount\",\"type\":\"BIGINT\",\"redacted\":false}]," +
            "\"rows\":[[1,10],[2,20]],\"total_rows\":2,\"limit\":50,\"sliced\":false}}",
            json);
        // An explicit run id reads the same run.
        Assert.Equal(json, await Preview(p, "stg_orders", runId: runId));
    }

    [Fact]
    public async Task Preview_limit_bounds_the_rows()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Preview(p, "stg_orders", limit: 1)).RootElement.GetProperty("result");

        Assert.Equal(1, result.GetProperty("rows").GetArrayLength());
        Assert.Equal(1, result.GetProperty("limit").GetInt32());
        Assert.Equal(2, result.GetProperty("total_rows").GetInt64());
    }

    [Fact]
    public async Task Preview_carries_redaction_through_to_columns_and_cells()
    {
        using var p = new TempProject();
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ncolumns:\n  - name: amount\n    redact: true\n");
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Preview(p, "stg_orders")).RootElement.GetProperty("result");

        var columns = result.GetProperty("columns");
        Assert.False(columns[0].GetProperty("redacted").GetBoolean());
        Assert.True(columns[1].GetProperty("redacted").GetBoolean());
        var rows = result.GetProperty("rows");
        Assert.Equal(2, rows.GetArrayLength());
        Assert.All(rows.EnumerateArray(),
            row => Assert.Equal(Pz.Engine.Preview.PreviewSampler.Redacted, row[1].GetString()));
    }

    private static void MarkPii(TempProject p)
    {
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ncolumns:\n  - name: amount\n    pii: true\n    description: Buyer spend\n");
    }

    [Fact]
    public async Task Preview_masks_a_pii_column_from_the_AI_actor_but_a_person_still_sees_it()
    {
        using var p = new TempProject();
        MarkPii(p);
        var runId = await RunProjectAsync(p);

        var viaMcp = await Preview(p, "stg_orders");
        var result = JsonDocument.Parse(viaMcp).RootElement.GetProperty("result");
        Assert.True(result.GetProperty("columns")[1].GetProperty("redacted").GetBoolean());
        Assert.All(result.GetProperty("rows").EnumerateArray(),
            row => Assert.Equal(Pz.Engine.Preview.PreviewSampler.Redacted, row[1].GetString()));

        var human = await Services().PreviewRunAsync(
            Path.Combine(p.Dir, ".pz", "runs", runId), runId, "stg_orders", 10, CancellationToken.None);
        Assert.False(human.Value!.Columns[1].Redacted);
        Assert.DoesNotContain(human.Value.Rows, row => row[1].Text == Pz.Engine.Preview.PreviewSampler.Redacted);
        Assert.All(human.Value.Rows, row => Assert.NotNull(row[1].Text));
    }

    [Fact]
    public async Task Preview_fresh_masks_a_pii_column_from_the_AI_actor()
    {
        using var p = new TempProject();
        MarkPii(p);

        var result = JsonDocument.Parse(await Preview(p, "stg_orders", fresh: true)).RootElement.GetProperty("result");

        Assert.True(result.GetProperty("columns")[1].GetProperty("redacted").GetBoolean());
        Assert.All(result.GetProperty("rows").EnumerateArray(),
            row => Assert.Equal(Pz.Engine.Preview.PreviewSampler.Redacted, row[1].GetString()));
    }

    [Fact]
    public async Task StagingQuery_refuses_a_run_with_a_pii_column_for_the_AI_actor_only()
    {
        using var p = new TempProject();
        MarkPii(p);
        var runId = await RunProjectAsync(p);

        var json = await Query(p, "select amount from staging.stg_orders");

        SingleError(json, PzErrorCode.McpStagingQueryRedacted);
        Assert.False(JsonDocument.Parse(json).RootElement.TryGetProperty("result", out _));

        // A person at the CLI is not an AI actor: the same run answers.
        var person = await Services().QueryStagingAsync(Path.Combine(p.Dir, ".pz", "runs", runId), runId,
            "select amount from staging.stg_orders", 10, refuseRedactedRuns: true, CancellationToken.None);
        Assert.True(person.Ok);
        Assert.NotEmpty(person.Value!.Rows);
    }

    private static void MarkPiiOnTheSourceOnly(TempProject p)
    {
        var connections = Path.Combine(p.Dir, "connections.yml");
        File.WriteAllText(connections, File.ReadAllText(connections).Replace(
            "    orders:\n      read:", "    orders:\n      columns:\n        - name: amount\n          pii: true\n      read:", StringComparison.Ordinal));
        Assert.Contains("pii: true", File.ReadAllText(connections), StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_column_marked_pii_only_on_the_source_is_masked_where_it_passes_through_unmarked()
    {
        using var p = new TempProject();
        MarkPiiOnTheSourceOnly(p);
        await RunProjectAsync(p);

        foreach (var fresh in new[] { false, true })
        {
            var result = JsonDocument.Parse(await Preview(p, "stg_orders", fresh: fresh)).RootElement.GetProperty("result");
            Assert.True(result.GetProperty("columns")[1].GetProperty("redacted").GetBoolean());
            Assert.All(result.GetProperty("rows").EnumerateArray(),
                row => Assert.Equal(Pz.Engine.Preview.PreviewSampler.Redacted, row[1].GetString()));
        }
    }

    [Fact]
    public async Task StagingQuery_is_refused_while_any_column_is_marked_anywhere_and_preview_when_marks_are_unknown()
    {
        using var p = new TempProject();
        MarkPiiOnTheSourceOnly(p);
        await RunProjectAsync(p);

        SingleError(await Query(p, "select id from staging.stg_orders"), PzErrorCode.McpStagingQueryRedacted);
        // No SQL runs at all: a cast that would fail on a marked value cannot echo it.
        SingleError(await Query(p, "select cast(amount::varchar || 'x' as integer) from staging.stg_orders"),
            PzErrorCode.McpStagingQueryRedacted);

        p.WritePipeline("broken", "select * from {{ ref('no_such_pipeline') }}\n");
        SingleError(await Preview(p, "stg_orders"), PzErrorCode.PreviewUnavailable);
    }

    [Fact]
    public async Task StagingQuery_runs_no_sql_once_a_column_is_marked_after_the_run()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);
        MarkPii(p);

        // A failing cast would put the value in DuckDB's error text: it never runs.
        SingleError(await Query(p, "select cast('v' || amount::varchar as integer) from staging.stg_orders"),
            PzErrorCode.McpStagingQueryRedacted);
    }

    [Fact]
    public async Task Preview_fresh_computes_the_node_without_a_run()
    {
        using var p = new TempProject();

        var result = JsonDocument.Parse(await Preview(p, "stg_orders", fresh: true)).RootElement.GetProperty("result");

        Assert.Equal("fresh", result.GetProperty("mode").GetString());
        Assert.Equal(JsonValueKind.Null, result.GetProperty("run_id").ValueKind);
        Assert.Equal(JsonValueKind.Null, result.GetProperty("total_rows").ValueKind);
        Assert.True(result.GetProperty("sliced").GetBoolean());
        Assert.Equal("[[1,10],[2,20]]", result.GetProperty("rows").GetRawText());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, ".pz", "runs")));
    }

    [Fact]
    public async Task Preview_without_a_run_answers_PZ0502_with_the_way_forward()
    {
        using var p = new TempProject();

        var error = SingleError(await Preview(p, "stg_orders"), PzErrorCode.NoPriorRun);

        Assert.Contains("fresh=true", error.GetProperty("next_step").GetString());
    }

    [Fact]
    public async Task Preview_of_an_unknown_node_answers_PZ0210_from_a_run_and_fresh()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);

        SingleError(await Preview(p, "no_such_node"), PzErrorCode.SelectorNoMatch);
        SingleError(await Preview(p, "no_such_node", fresh: true), PzErrorCode.SelectorNoMatch);
    }

    [Fact]
    public async Task Preview_of_a_sink_is_not_previewable()
    {
        using var p = new TempProject();

        SingleError(await Preview(p, "out.orders_out", fresh: true), PzErrorCode.PreviewNodeNotPreviewable);
    }

    [Fact]
    public async Task Preview_reports_every_option_break_at_once()
    {
        using var p = new TempProject();

        var root = JsonDocument.Parse(await Preview(p, "stg_orders", runId: "../x", limit: 9999, slice: 5, vars: "{}"))
            .RootElement;

        var errors = root.GetProperty("errors");
        Assert.Equal(4, errors.GetArrayLength());
        Assert.All(errors.EnumerateArray(), e => Assert.Equal(PzErrorCode.PreviewOptionsInvalid, e.GetProperty("code").GetString()));
    }

    [Fact]
    public async Task Preview_fresh_with_bad_vars_json_is_an_error_envelope()
    {
        using var p = new TempProject();

        var root = JsonDocument.Parse(await Preview(p, "stg_orders", fresh: true, vars: "[1]")).RootElement;

        Assert.False(root.GetProperty("ok").GetBoolean());
        Assert.False(string.IsNullOrWhiteSpace(root.GetProperty("errors")[0].GetProperty("next_step").GetString()));
    }

    [Fact]
    public async Task StagingQuery_returns_the_exact_envelope_for_one_select()
    {
        using var p = new TempProject();
        var runId = await RunProjectAsync(p);

        var json = await Query(p, "select id, amount from staging.stg_orders order by id;");

        Assert.Equal(
            "{\"ok\":true,\"result\":{\"run_id\":\"" + runId + "\"," +
            "\"columns\":[{\"name\":\"id\",\"type\":\"BIGINT\"},{\"name\":\"amount\",\"type\":\"BIGINT\"}]," +
            "\"rows\":[[1,10],[2,20]],\"limit\":50,\"truncated\":false}}",
            json);
    }

    [Fact]
    public async Task StagingQuery_truncates_at_the_limit()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Query(p, "select id from staging.stg_orders order by id", limit: 1))
            .RootElement.GetProperty("result");

        Assert.Equal("[[1]]", result.GetProperty("rows").GetRawText());
        Assert.True(result.GetProperty("truncated").GetBoolean());
    }

    [Theory]
    [InlineData("delete from staging.stg_orders")]
    [InlineData("create table staging.x as select 1")]
    [InlineData("select 1; select 2")]
    [InlineData("select * from read_csv('/etc/passwd')")]
    public async Task StagingQuery_refuses_anything_but_one_read_only_select(string sql)
    {
        using var p = new TempProject();
        await RunProjectAsync(p);

        SingleError(await Query(p, sql), PzErrorCode.StagingQueryFailed);

        // The staged data is untouched.
        var rows = JsonDocument.Parse(await Query(p, "select count(*) from staging.stg_orders"))
            .RootElement.GetProperty("result").GetProperty("rows").GetRawText();
        Assert.Equal("[[2]]", rows);
    }

    [Fact]
    public async Task StagingQuery_without_a_run_answers_PZ0502_and_with_bad_options_PZ0544()
    {
        using var p = new TempProject();

        SingleError(await Query(p, "select 1"), PzErrorCode.NoPriorRun);

        var errors = JsonDocument.Parse(await Query(p, "  ;", runId: "a/b", limit: 0)).RootElement.GetProperty("errors");
        Assert.Equal(3, errors.GetArrayLength());
        Assert.All(errors.EnumerateArray(), e => Assert.Equal(PzErrorCode.StagingQueryOptionsInvalid, e.GetProperty("code").GetString()));
    }

    [Fact]
    public async Task Runs_lists_prior_runs_newest_first_with_the_pz_runs_facts()
    {
        using var p = new TempProject();
        Assert.Equal("{\"ok\":true,\"result\":{\"runs\":[]}}", HistoryTools.Runs(p.Dir, 20, Services()));

        var runId = await RunProjectAsync(p);
        var runs = JsonDocument.Parse(HistoryTools.Runs(p.Dir, 20, Services()))
            .RootElement.GetProperty("result").GetProperty("runs");

        Assert.Equal(1, runs.GetArrayLength());
        var run = runs[0];
        Assert.Equal(runId, run.GetProperty("run_id").GetString());
        Assert.Equal("run", run.GetProperty("command").GetString());
        Assert.Equal("success", run.GetProperty("status").GetString());
        Assert.Equal(JsonValueKind.String, run.GetProperty("started_at").ValueKind);
        Assert.Equal(JsonValueKind.String, run.GetProperty("finished_at").ValueKind);
        Assert.True(run.GetProperty("duration_ms").GetInt64() >= 0);
        Assert.True(run.GetProperty("succeeded").GetInt32() > 0);
        Assert.Equal(0, run.GetProperty("failed").GetInt32());
        Assert.Equal(0, run.GetProperty("skipped").GetInt32());
        Assert.Equal(0, run.GetProperty("reused").GetInt32());
        Assert.Equal(0, run.GetProperty("carried_forward").GetInt32());
        Assert.DoesNotContain("message", run.GetRawText());
    }

    [Fact]
    public async Task Runs_honours_limit_and_refuses_a_non_positive_one()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);
        await RunProjectAsync(p);

        var runs = JsonDocument.Parse(HistoryTools.Runs(p.Dir, 1, Services()))
            .RootElement.GetProperty("result").GetProperty("runs");
        Assert.Equal(1, runs.GetArrayLength());

        SingleError(HistoryTools.Runs(p.Dir, 0, Services()), PzErrorCode.RunsLimitInvalid);
    }

    [Fact]
    public async Task Run_select_runs_only_the_selected_node_and_vars_must_be_valid_json()
    {
        using var p = new TempProject();

        var selected = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, [], false, false, Services(), CancellationToken.None, select: "stg_orders"));
        var names = selected.RootElement.GetProperty("result").GetProperty("nodes")
            .EnumerateArray().Select(n => n.GetProperty("name").GetString()).ToList();
        Assert.Contains("stg_orders", names);
        Assert.DoesNotContain("orders_out", names);

        var both = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, Services(), CancellationToken.None, select: "stg_orders"));
        Assert.Equal(PzErrorCode.SelectionConflict,
            both.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());

        var badVars = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, Services(), CancellationToken.None, varsJson: "[1]"));
        Assert.False(badVars.RootElement.GetProperty("ok").GetBoolean());
    }

    // ---- PZ0606 on the configuration that actually executes ---------------------------------------
    // The YAML-level guard cannot see options declared as source() keyword arguments, nor what a vars
    // override feeds into them: both exist only after compilation.

    private static TempProject KwargProject(string pathExpr)
    {
        var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "project.yml"),
            "name: mcp_test\nversion: \"0.1.0\"\nvars:\n  p: data/orders.csv\n");
        p.WritePipeline("leak", "select * from {{ source('raw', 'ext', path: " + pathExpr + ", format: 'csv') }}\n");
        return p;
    }

    private static void AssertRefusedBeforeAnyComputation(TempProject p, string json)
    {
        var root = JsonDocument.Parse(json).RootElement;
        Assert.False(root.GetProperty("ok").GetBoolean());
        Assert.Equal(PzErrorCode.McpPathEscapesProject, root.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, ".pz", "runs")));
    }

    [Theory]
    [InlineData("'/etc/passwd'", null)]
    [InlineData("'../../etc/passwd'", null)]
    [InlineData("var('p')", "{\"p\": \"/etc/passwd\"}")]
    [InlineData("var('p')", "{\"p\": \"../../etc/passwd\"}")]
    public async Task Fresh_preview_refuses_a_kwarg_path_that_escapes_the_project(string pathExpr, string? vars)
    {
        using var p = KwargProject(pathExpr);

        AssertRefusedBeforeAnyComputation(p, await Preview(p, "leak", fresh: true, vars: vars));
    }

    [Theory]
    [InlineData("'/etc/passwd'", null)]
    [InlineData("var('p')", "{\"p\": \"/etc/passwd\"}")]
    [InlineData("var('p')", "{\"p\": \"../../etc/passwd\"}")]
    public async Task Run_refuses_a_kwarg_path_that_escapes_the_project(string pathExpr, string? vars)
    {
        using var p = KwargProject(pathExpr);

        AssertRefusedBeforeAnyComputation(p, await ExecutionTools.RunAsync(
            p.Dir, ["leak"], false, false, Services(), CancellationToken.None, varsJson: vars));
    }

    [Fact]
    public async Task A_var_that_stays_inside_the_project_is_not_refused()
    {
        using var p = KwargProject("var('p')");

        var result = JsonDocument.Parse(await Preview(p, "leak", fresh: true, vars: "{\"p\": \"data/orders.csv\"}"))
            .RootElement;

        Assert.True(result.GetProperty("ok").GetBoolean());
    }

    [Fact]
    public async Task StagingQuery_refuses_a_run_with_a_redacted_column_and_returns_nothing()
    {
        using var p = new TempProject();
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ncolumns:\n  - name: amount\n    redact: true\n");
        await RunProjectAsync(p);

        var json = await Query(p, "select amount from staging.stg_orders");

        var error = SingleError(json, PzErrorCode.McpStagingQueryRedacted);
        Assert.Contains("pz_preview", error.GetProperty("next_step").GetString());
        Assert.DoesNotContain("rows", json);
        Assert.False(JsonDocument.Parse(json).RootElement.TryGetProperty("result", out _));
    }

    [Fact]
    public async Task StagingQuery_refuses_a_run_whose_preview_index_is_missing()
    {
        using var p = new TempProject();
        var runId = await RunProjectAsync(p);
        var staging = Path.Combine(p.Dir, ".pz", "runs", runId, "staging.duckdb");
        await using (var duck = Pz.DuckDb.DuckSession.Open(staging))
        {
            await duck.ExecuteAsync("drop table pz_meta.preview_nodes", CancellationToken.None);
        }

        var error = SingleError(await Query(p, "select 1"), PzErrorCode.McpStagingQueryRedacted);
        Assert.Contains("older pz", error.GetProperty("message").GetString());
    }
}
