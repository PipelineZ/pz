using System.Text.Json;
using Pz.Mcp;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>pz_run / pz_retry / pz_run_results -- runs the real TempProject end to end
/// through DuckDB + the localfiles connector (no docker, no network). <see cref="RealServices"/> is
/// a plain <c>PzHost</c> -- the same one `pz mcp` itself uses --
/// rather than a duplicated set of fields, so the CLI verb and these tests share exactly one
/// construction.</summary>
// Redirects the process-global Console to assert on what a run says: it must not share the console with the
// classes that run projects in parallel, or their lines land in this test's capture.
[Collection(ConsoleSerialized.Name)]
public class ExecutionToolsTests
{
    private static Pz.Host.PzHost RealServices() => new();

    [Fact]
    public async Task Run_executes_the_temp_project_end_to_end_and_returns_node_results()
    {
        using var p = new TempProject();
        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("success", doc.RootElement.GetProperty("result").GetProperty("status").GetString());
        Assert.Equal(0, doc.RootElement.GetProperty("result").GetProperty("exit_code").GetInt32());
        var nodes = doc.RootElement.GetProperty("result").GetProperty("nodes");
        Assert.True(nodes.GetArrayLength() > 0);
        Assert.True(Directory.EnumerateFiles(Path.Combine(p.Dir, "out"), "*", SearchOption.AllDirectories).Any());
    }

    /// <summary>`pz mcp` parks Console.Out onto stderr, so a run's own console output -- its NDJSON events and its
    /// summary line -- is what an MCP client's server log shows. It is said on stderr by name now, and these are
    /// its bytes: one NDJSON line per event (the <c>docs/events.md</c> shape), <c>run_started</c> first and
    /// <c>run_completed</c> last, then the one summary line, and no note or warning on a clean run. Console.Out is
    /// parked onto the same writer here exactly as `pz mcp` does.</summary>
    // ---- sandbox runs ---------------------------------------------------------------------------

    [Fact]
    public async Task Sandbox_run_returns_the_change_report_and_leaves_the_real_sink_untouched()
    {
        using var p = new TempProject();
        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, slice: 1, allowRun: false, allowData: true));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        var result = doc.RootElement.GetProperty("result");
        Assert.Equal("sandbox", result.GetProperty("command").GetString());
        Assert.Equal(0, result.GetProperty("exit_code").GetInt32());
        var report = result.GetProperty("change_report");
        Assert.Equal(1, report.GetProperty("slice").GetInt32());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, "out")));
        Assert.True(File.Exists(Path.Combine(
            p.Dir, ".pz", "sandbox", result.GetProperty("run_id").GetString()!, "change_report.json")));
        Assert.False(Directory.Exists(Path.Combine(p.Dir, ".pz", "runs")));
    }

    [Fact]
    public async Task A_sandbox_envelope_and_its_change_report_carry_no_cell_value_while_the_project_marks_a_column()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"), "id,amount\n1,987654\n");
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ncolumns:\n  - { name: id, pii: true }\n" +
            "checks:\n  - accepted_values: { column: amount, values: [1] }\n");

        var envelope = await ExecutionTools.RunAsync(
            p.Dir, flowNames: [], all: true, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, slice: 10, allowRun: true, allowData: false);

        // Without --allow-data the report has no sink samples: the check's message is the one place a cell could be.
        var result = JsonDocument.Parse(envelope).RootElement.GetProperty("result");
        var report = File.ReadAllText(Path.Combine(
            p.Dir, ".pz", "sandbox", result.GetProperty("run_id").GetString()!, "change_report.json"));
        Assert.Contains("unexpected_rows=1 rows", envelope, StringComparison.Ordinal);
        Assert.Contains("unexpected_rows=1 rows", report, StringComparison.Ordinal);
        Assert.DoesNotContain("987654", envelope, StringComparison.Ordinal);
        Assert.DoesNotContain("987654", report, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_sandbox_change_report_withholds_watermark_values_from_the_agent_while_anything_is_marked()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"), "id,amount\n41234,10\n");
        // A typed read contract: an incremental cursor needs its type.
        File.WriteAllText(Path.Combine(p.Dir, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: data/orders.csv\n" +
            "        format: csv\n        columns:\n          id: bigint\n          amount: bigint\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        p.WritePipeline("stg_orders",
            "select id, amount\nfrom {{ source('raw', 'orders') }}\nwhere id > {{ watermark('raw', 'orders') }}\n");
        p.WritePipeline("orders_out",
            "INSERT INTO {{ sink('out', 'orders_out', format: 'csv', strategy: 'append', duplicates: 'accept') }}\n" +
            "select * from {{ ref('stg_orders') }}\n");
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"),
            "pipeline: stg_orders\ncolumns:\n  - { name: amount, pii: true }\n");

        var envelope = await ExecutionTools.RunAsync(
            p.Dir, flowNames: [], all: true, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, slice: 10, allowRun: true, allowData: false);

        Assert.True(JsonDocument.Parse(envelope).RootElement.GetProperty("ok").GetBoolean(), envelope);
        var report = JsonDocument.Parse(envelope).RootElement.GetProperty("result").GetProperty("change_report");
        var watermark = report.GetProperty("effects").GetProperty("sources")[0].GetProperty("watermark");
        Assert.Equal("id", watermark.GetProperty("column").GetString());
        Assert.Equal("marked", watermark.GetProperty("withheld").GetString());
        Assert.False(watermark.TryGetProperty("to", out _));
        Assert.DoesNotContain("41234", envelope, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_real_run_is_refused_without_allow_run_and_slice_or_compare_need_a_sandbox()
    {
        using var p = new TempProject();
        var real = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            allowRun: false, allowData: true));
        Assert.False(real.RootElement.GetProperty("ok").GetBoolean());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, "out")));

        var slice = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            slice: 5));
        Assert.False(slice.RootElement.GetProperty("ok").GetBoolean());
    }

    [Fact]
    public async Task Compare_and_sample_rows_need_allow_data()
    {
        using var p = new TempProject();
        var compare = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, compare: true, allowRun: true, allowData: false));
        Assert.False(compare.RootElement.GetProperty("ok").GetBoolean());

        var noData = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, allowRun: true, allowData: false));
        Assert.True(noData.RootElement.GetProperty("ok").GetBoolean());
        Assert.DoesNotContain("\"samples\"", noData.RootElement.GetProperty("result").GetProperty("change_report").GetRawText());

        var withData = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None,
            sandbox: true, compare: true, allowRun: true, allowData: true));
        Assert.True(withData.RootElement.GetProperty("ok").GetBoolean());
        var report = withData.RootElement.GetProperty("result").GetProperty("change_report");
        Assert.Contains("\"samples\"", report.GetRawText());
        Assert.Equal(1, report.GetProperty("compare").GetProperty("sinks").GetArrayLength());
        Assert.Equal(1, report.GetProperty("summary").GetProperty("outputs").GetArrayLength());
        Assert.False(string.IsNullOrEmpty(report.GetProperty("summary").GetProperty("headline").GetString()));
    }

    [Fact]
    public async Task Run_says_its_events_and_summary_on_stderr_exactly_as_the_parked_console_did()
    {
        using var p = new TempProject();
        var stderr = new StringWriter();
        var originalOut = Console.Out;
        var originalErr = Console.Error;
        Console.SetError(stderr);
        Console.SetOut(Console.Error);
        string envelope;
        try
        {
            envelope = await ExecutionTools.RunAsync(
                p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None);
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }

        var doc = JsonDocument.Parse(envelope);
        var runId = doc.RootElement.GetProperty("result").GetProperty("run_id").GetString()!;
        // Console writes Environment.NewLine, so lines end in \r\n on Windows.
        var ours = stderr.ToString().Split(["\r\n", "\n"], StringSplitOptions.RemoveEmptyEntries)
            .Where(l => l.Contains(runId, StringComparison.Ordinal)).ToList();

        var events = ours.Where(l => l.StartsWith('{')).Select(l => JsonDocument.Parse(l).RootElement).ToList();
        Assert.Equal("run_started", events[0].GetProperty("event").GetString());
        Assert.Equal("run_completed", events[^1].GetProperty("event").GetString());
        Assert.All(events, e => Assert.Equal(runId, e.GetProperty("runId").GetString()));
        var nodes = doc.RootElement.GetProperty("result").GetProperty("nodes").GetArrayLength();
        Assert.Equal(nodes, events.Count(e => e.GetProperty("event").GetString() == "node_completed"));
        // The summary is the last of this run's lines, after run_completed, verbatim and without a prefix.
        var summary = ours[^1];
        Assert.Equal(ours.Count - 1, ours.IndexOf(summary));
        Assert.Matches($@"^run {runId}: \d+ succeeded, 0 failed, 0 skipped \(.*run_results\.json\)$", summary);
        Assert.DoesNotContain("note: ", stderr.ToString());
        Assert.DoesNotContain("warning: ", stderr.ToString());
    }

    [Fact]
    public async Task Run_with_broken_pipeline_sql_is_refused_before_any_run_dir_is_created()
    {
        // Fix round 1, Finding 1: the tier-4 SqlDryCompiler pre-flight must run BEFORE ExecuteRun opens
        // a run dir/staging DB/connectors -- broken pipeline SQL must never reach real execution. A
        // declared `columns:` contract on the source is required for SqlDryCompiler to actually evaluate
        // downstream SQL at all (a contract-less dataset is "undeclared" -> unavailable -> the dependent
        // pipeline is recorded as skipped, never errored -- see SqlDryCompiler's own doc comment), so this
        // test declares one rather than relying on TempProject's default contract-less `raw.orders`.
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "connections.yml"),
            """
            raw:
              connector: localfiles
              entities:
                orders:
                  read:
                    path: data/orders.csv
                    format: csv
                    columns:
                      id: bigint
                      amount: double

            out:
              connector: localfiles
              root: out
            """ + "\n");
        p.WritePipeline("stg_orders", "select id, no_such_column\nfrom {{ source('raw', 'orders') }}\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0401", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());

        var runsDir = Path.Combine(p.Dir, ".pz", "runs");
        Assert.True(!Directory.Exists(runsDir) || !Directory.EnumerateDirectories(runsDir).Any());
    }

    // `on_source_drift: warn` drift warnings are RUN-TIME events --
    // `pz run` prints them via the console renderer, but an MCP caller has no console, so they must
    // ride the envelope's `warnings` array or agent-driven operation gets silent drift. First run
    // seeds the baseline silently; the second run, against a file that retypes a column the pipeline
    // reads, must warn. (Native scans stage only the columns the pipeline reads, so an added unread
    // column is not observable drift.)
    [Fact]
    public async Task Run_surfaces_run_time_drift_warnings_in_the_result()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "project.yml"),
            "name: mcp_test\nversion: \"0.1.0\"\non_source_drift: warn\n");

        var first = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        Assert.True(first.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(0, first.RootElement.GetProperty("result").GetProperty("warnings").GetArrayLength());

        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"), "id,amount\n1,ten\n2,twenty\n");

        var second = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.True(second.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("success", second.RootElement.GetProperty("result").GetProperty("status").GetString());
        var warnings = second.RootElement.GetProperty("result").GetProperty("warnings").EnumerateArray().ToList();
        var drift = Assert.Single(warnings);
        Assert.Equal("PZ0331", drift.GetProperty("code").GetString());
        Assert.Contains("schema drift", drift.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("amount", drift.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    // A contract-less csv column of whole numbers beyond 2^53, written with a decimal point, is
    // auto-detected as DOUBLE and silently loses digits; the run must surface the PZ0523 lossy-integer
    // warning in the envelope's `warnings` array, same channel as drift/PZ0522. (Plain integers beyond
    // int64 are detected as HUGEINT and lose nothing, so they raise no warning.)
    [Fact]
    public async Task Run_surfaces_lossy_integer_inference_warnings_in_the_result()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"),
            "id,amount\n12345678901234567890.0,10\n98765432109876543210.0,20\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        var warnings = doc.RootElement.GetProperty("result").GetProperty("warnings").EnumerateArray().ToList();
        var lossy = Assert.Single(warnings);
        Assert.Equal("PZ0523", lossy.GetProperty("code").GetString());
        Assert.Contains("id", lossy.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("columns:", lossy.GetProperty("hint").GetString(), StringComparison.Ordinal);
    }

    // A contract-less csv date column whose every
    // value is day/month-ambiguous is parsed with an assumed field order; the run must surface the
    // PZ0524 ambiguous-date warning in the envelope's `warnings` array.
    [Fact]
    public async Task Run_surfaces_ambiguous_date_inference_warnings_in_the_result()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"),
            "id,amount\n1,01/02/2024\n2,03/04/2024\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        var warnings = doc.RootElement.GetProperty("result").GetProperty("warnings").EnumerateArray().ToList();
        var ambiguous = Assert.Single(warnings);
        Assert.Equal("PZ0524", ambiguous.GetProperty("code").GetString());
        Assert.Contains("amount", ambiguous.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Contains("ISO 8601", ambiguous.GetProperty("hint").GetString(), StringComparison.Ordinal);
    }

    // A failed node's PZ#### code and message are in run_results.json and must also ride the
    // envelope's `nodes[]` -- otherwise an MCP caller sees only status "failed" with no way to learn
    // why without shell access to the artifact file.
    [Fact]
    public async Task Run_surfaces_node_error_details_in_the_result_nodes()
    {
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "connections.yml"),
            """
            raw:
              connector: localfiles
              entities:
                orders:
                  read:
                    path: data/orders.csv
                    format: csv
                    columns:
                      id: bigint
                      amount: double

            out:
              connector: localfiles
              root: out
            """ + "\n");
        File.WriteAllText(Path.Combine(p.Dir, "data", "orders.csv"), "id,amount\nnot_a_number,10\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("completed_with_failures",
            doc.RootElement.GetProperty("result").GetProperty("status").GetString());
        var failed = doc.RootElement.GetProperty("result").GetProperty("nodes").EnumerateArray()
            .Single(n => n.GetProperty("status").GetString() == "failed");
        var error = failed.GetProperty("error");
        Assert.StartsWith("PZ", error.GetProperty("code").GetString(), StringComparison.Ordinal);
        Assert.False(string.IsNullOrEmpty(error.GetProperty("message").GetString()));

        // The class and fingerprint ride the same object, and a successful node has no error at all.
        var errorClass = error.GetProperty("class").GetString()!;
        var fingerprint = error.GetProperty("fingerprint").GetString()!;
        Assert.False(string.IsNullOrEmpty(errorClass));
        Assert.Matches("^fp1:[0-9a-f]{16}$", fingerprint);
        Assert.All(doc.RootElement.GetProperty("result").GetProperty("nodes").EnumerateArray()
            .Where(n => n.GetProperty("status").GetString() == "success"),
            n => Assert.False(n.TryGetProperty("error", out _)));

        // pz_run_results reads the same fields back from the run_results.json the run wrote.
        var again = JsonDocument.Parse(ExecutionTools.RunResults(p.Dir, null, RealServices()));
        var readBack = again.RootElement.GetProperty("result").GetProperty("nodes").EnumerateArray()
            .Single(n => n.GetProperty("status").GetString() == "failed").GetProperty("error");
        Assert.Equal(errorClass, readBack.GetProperty("class").GetString());
        Assert.Equal(fingerprint, readBack.GetProperty("fingerprint").GetString());
    }

    [Fact]
    public async Task Run_surfaces_compile_notices_and_warnings_in_the_result()
    {
        // Fix round 1, Finding 2: a YAML-declared incremental cursor (`sync: {mode: incremental,
        // cursor: …}`) with no `columns:` contract on its source produces DagCompiler's "cursor
        // unverified until --connect / first run" compile notice -- `pz run` prints it as a `note:`
        // line; this proves the MCP result envelope carries the same information instead of silently
        // discarding it. (The SQL-declared route, i.e. `watermark()` calls in pipeline SQL, is
        // deliberately NOT used here -- it produces no such notice; type ambiguity there is
        // resolved from the stored watermark itself, which is the whole point of that route
        // needing no contract at all.)
        using var p = new TempProject();
        File.WriteAllText(Path.Combine(p.Dir, "connections.yml"),
            """
            raw:
              connector: localfiles
              entities:
                orders:
                  read:
                    path: data/orders.csv
                    format: csv
                    sync:
                      mode: incremental
                      cursor: amount

            out:
              connector: localfiles
              root: out
            """ + "\n");
        // Marking `raw.orders` incremental makes the existing `strategy: 'replace'` sink a PZ0335
        // (delivery-guarantees: replace fed by an incremental dataset would discard prior rows) --
        // switch to the append + explicit-consent surface that combination requires (PZ0214's escape
        // hatch), matching this project's own delivery-guarantees rules rather than fighting them.
        p.WritePipeline("orders_out",
            "INSERT INTO {{ sink('out', 'orders_out', format: 'csv', strategy: 'append', duplicates: 'accept') }}\n" +
            "select * from {{ ref('stg_orders') }}\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, flowNames: ["orders_out"], all: false, fullRefresh: false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        var notices = doc.RootElement.GetProperty("result").GetProperty("notices");
        Assert.True(notices.GetArrayLength() > 0);
        Assert.Contains(notices.EnumerateArray(), n => n.GetString()!.Contains("unverified until"));
        // warnings is always present (possibly empty) matching pz_compile's own result shape.
        Assert.True(doc.RootElement.GetProperty("result").TryGetProperty("warnings", out _));
    }

    [Fact]
    public async Task Run_while_lock_held_returns_pz0604()
    {
        using var p = new TempProject();
        var runDir = Path.Combine(p.Dir, ".pz", "runs", "fake");
        using var held = Pz.Engine.Execution.RunDirLock.Acquire(runDir);

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));

        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0604", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }

    [Fact]
    public async Task Retry_with_no_prior_run_is_enveloped_as_no_prior_run()
    {
        using var p = new TempProject();

        var doc = JsonDocument.Parse(await ExecutionTools.RetryAsync(
            p.Dir, fullRefresh: false, RealServices(), CancellationToken.None));

        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0502", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }

    [Fact]
    public async Task Retry_after_a_successful_run_reports_nothing_to_retry()
    {
        using var p = new TempProject();
        var runDoc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        Assert.True(runDoc.RootElement.GetProperty("ok").GetBoolean());

        var doc = JsonDocument.Parse(await ExecutionTools.RetryAsync(
            p.Dir, fullRefresh: false, RealServices(), CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Contains("nothing to retry", doc.RootElement.GetProperty("result").GetProperty("note").GetString());
    }

    [Fact]
    public async Task Retry_carries_the_changed_node_notices_the_cli_prints()
    {
        // `pz retry` prints "note: <node> changed since the failed run" per stale node. They are the
        // entire explanation for a "nothing to retry (project changed)" outcome, so the MCP adapter
        // must not discard them -- they ride the envelope's notices[].
        using var p = new TempProject();
        // Contract-less source => SqlDryCompiler skips the dependent pipeline (see
        // Run_with_broken_pipeline_sql_is_refused... for the contrasting contract case), so this bad
        // column survives the tier-4 pre-flight and fails at execution -- giving a failed prior run.
        p.WritePipeline("stg_orders", "select id, no_such_column\nfrom {{ source('raw', 'orders') }}\n");
        var runDoc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        Assert.NotEqual(0, runDoc.RootElement.GetProperty("result").GetProperty("exit_code").GetInt32());

        // Editing the failed pipeline re-hashes its content-addressed node id, so retry drops it with
        // the changed-since-the-failed-run note rather than re-running it.
        p.WritePipeline("stg_orders", "select id, still_no_such_column\nfrom {{ source('raw', 'orders') }}\n");

        var doc = JsonDocument.Parse(await ExecutionTools.RetryAsync(
            p.Dir, fullRefresh: false, RealServices(), CancellationToken.None));

        var notices = doc.RootElement.GetProperty("result").GetProperty("notices");
        Assert.Contains(notices.EnumerateArray(), n => n.GetString()!.Contains("changed since the failed run"));
    }

    // A state backend's config failure (PZ0125/PZ0518/PZ0519) that escapes a retry after its run directory exists
    // has always been an error of the CALL: ok:false with the error, never an ok:true result.
    [Fact]
    public async Task Retry_whose_run_throws_a_config_exception_is_an_error_envelope()
    {
        using var p = new TempProject();
        p.WritePipeline("stg_orders", "select id, no_such_column\nfrom {{ source('raw', 'orders') }}\n");
        var runDoc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        Assert.NotEqual(0, runDoc.RootElement.GetProperty("result").GetProperty("exit_code").GetInt32());

        var thrown = new Pz.Core.Validation.PzError(
            Pz.Core.Validation.PzErrorCode.UnexpectedEngineFailure, "the state backend is unreachable", null, null, "check it");
        var services = new Pz.Host.PzHost(new Pz.Host.HostOptions
        {
            RegistryFactory = (_, _, _, _) => throw new Pz.Core.Validation.PzConfigException(thrown),
        });
        var runsBefore = Directory.GetDirectories(Path.Combine(p.Dir, ".pz", "runs")).Length;

        var doc = JsonDocument.Parse(await ExecutionTools.RetryAsync(
            p.Dir, fullRefresh: false, services, CancellationToken.None));

        // The run directory exists (the exception came after it was made) and the envelope is still the error.
        Assert.Equal(runsBefore + 1, Directory.GetDirectories(Path.Combine(p.Dir, ".pz", "runs")).Length);
        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        var error = Assert.Single(doc.RootElement.GetProperty("errors").EnumerateArray());
        Assert.Equal(thrown.Code, error.GetProperty("code").GetString());
        Assert.Equal(thrown.Message, error.GetProperty("message").GetString());
    }

    // The envelope must be tied to the run the tool actually executed, not to whatever reads back as
    // "latest" once it has finished.
    // Seed a run dir whose id sorts newest (run ids are zero-padded UTC timestamps, ordinal-sortable --
    // see RunResultsReader's own doc comment) BEFORE calling pz_run, simulating another run's artifacts
    // already sitting in .pz/runs/ with a "newer" id than whatever pz_run is about to produce. The old
    // ReadLatest()-after-the-fact code would report that seeded run's id and its one fake node instead
    // of the real run this call just performed.
    [Fact]
    public async Task Run_reports_the_run_it_just_executed_not_whatever_run_is_newest_on_disk()
    {
        using var p = new TempProject();
        var services = RealServices();
        var project = ProjectPhases.Load(p.Dir);
        var stores = services.OpenReadyState(project, p.Dir);
        const string seededFutureRunId = "99999999T999999999Z-ffff";
        stores.Artifacts.WriteSnapshot(seededFutureRunId, "9999-99-99T99:99:99.999Z",
            [new Pz.Engine.Execution.NodeResult(
                new Pz.Core.Dag.NodeId("fake_node"), Pz.Core.Dag.NodeKind.SourceLoad, "fake_node",
                Pz.Engine.Execution.NodeStatus.Success, 0, TimeSpan.Zero, null)],
            "success");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, services, CancellationToken.None));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        var runId = doc.RootElement.GetProperty("result").GetProperty("run_id").GetString();
        Assert.NotEqual(seededFutureRunId, runId);
        var nodeNames = doc.RootElement.GetProperty("result").GetProperty("nodes")
            .EnumerateArray().Select(n => n.GetProperty("name").GetString()).ToList();
        Assert.DoesNotContain("fake_node", nodeNames);
        Assert.Contains("orders_out", nodeNames);
    }

    // Every backend can walk its runs, so "which run did this call perform" has one answer on a remote
    // state store too -- never the newest run with a note attached.
    [Fact]
    public async Task Run_reports_its_own_run_on_a_state_backend_that_is_not_the_local_one()
    {
        using var p = new TempProject();
        var real = RealServices();
        const string seededFutureRunId = "99999999T999999999Z-ffff";
        var services = new Pz.Host.PzHost(new Pz.Host.HostOptions
        {
            StateDecorator = stores => stores with { Artifacts = new NotTheLocalStore(stores.Artifacts) },
        });
        real.OpenReadyState(ProjectPhases.Load(p.Dir), p.Dir).Artifacts.WriteSnapshot(
            seededFutureRunId, "9999-99-99T99:99:99.999Z",
            [new Pz.Engine.Execution.NodeResult(
                new Pz.Core.Dag.NodeId("fake_node"), Pz.Core.Dag.NodeKind.SourceLoad, "fake_node",
                Pz.Engine.Execution.NodeStatus.Success, 0, TimeSpan.Zero, null)],
            "success");

        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, services, CancellationToken.None));

        var result = doc.RootElement.GetProperty("result");
        Assert.NotEqual(seededFutureRunId, result.GetProperty("run_id").GetString());
        Assert.Contains("orders_out",
            result.GetProperty("nodes").EnumerateArray().Select(n => n.GetProperty("name").GetString()));
        Assert.False(result.TryGetProperty("note", out _));
    }

    /// <summary>Delegates everything, so the only thing it changes is not BEING the local store type.</summary>
    private sealed class NotTheLocalStore(Pz.Engine.Artifacts.IRunArtifactStore inner) : Pz.Engine.Artifacts.IRunArtifactStore
    {
        public void WriteSnapshot(string runId, string startedAtIso,
            IReadOnlyList<Pz.Engine.Execution.NodeResult> completed, string status, long? eventsDropped = null,
            Pz.Diagnostics.Events.RunPhasesPayload? phases = null,
            IReadOnlyList<Pz.DuckDb.LoadedExtension>? extensions = null, string? command = null) =>
            inner.WriteSnapshot(runId, startedAtIso, completed, status, eventsDropped, phases, extensions, command);

        public Pz.Engine.Artifacts.PriorRun? ReadLatest() => inner.ReadLatest();

        public IEnumerable<Pz.Engine.Artifacts.PriorRun> ReadAllNewestFirst() => inner.ReadAllNewestFirst();

        public IReadOnlyList<Pz.Engine.Artifacts.RunCandidate> ListCandidates() => inner.ListCandidates();

        public void Delete(string runId) => inner.Delete(runId);
    }

    [Fact]
    public async Task RunResults_with_no_id_reads_the_latest_run()
    {
        using var p = new TempProject();
        var runDoc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        Assert.True(runDoc.RootElement.GetProperty("ok").GetBoolean());
        var runId = runDoc.RootElement.GetProperty("result").GetProperty("run_id").GetString();

        var doc = JsonDocument.Parse(ExecutionTools.RunResults(p.Dir, null, RealServices()));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(runId, doc.RootElement.GetProperty("result").GetProperty("run_id").GetString());
        Assert.Equal("run", doc.RootElement.GetProperty("result").GetProperty("command").GetString());
        var nodes = doc.RootElement.GetProperty("result").GetProperty("nodes");
        Assert.True(nodes.GetArrayLength() > 0);
        Assert.Contains(
            nodes.EnumerateArray(), n => n.GetProperty("status").GetString() == "success");
    }

    [Fact]
    public async Task RunResults_by_explicit_id_finds_that_run_on_the_local_store()
    {
        using var p = new TempProject();
        var runDoc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, RealServices(), CancellationToken.None));
        var runId = runDoc.RootElement.GetProperty("result").GetProperty("run_id").GetString()!;

        var doc = JsonDocument.Parse(ExecutionTools.RunResults(p.Dir, runId, RealServices()));

        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal(runId, doc.RootElement.GetProperty("result").GetProperty("run_id").GetString());
    }

    [Fact]
    public void RunResults_for_an_unknown_id_is_an_enveloped_error()
    {
        using var p = new TempProject();

        var doc = JsonDocument.Parse(ExecutionTools.RunResults(p.Dir, "no-such-run", RealServices()));

        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0502", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }
}

/// <summary>Runs after every parallel test, alone: for tests that redirect Console.Out/Error.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ConsoleSerialized
{
    public const string Name = "console-serialized";
}
