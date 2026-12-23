using System.Text.Json;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;

namespace Pz.Host.Tests;

/// <summary>Check nodes report what they measured (<c>observed</c>) and sinks how fresh their data is (<c>dataAsOf</c>),
/// in run_results.json and node_completed; a value derived from a marked or hidden column is withheld everywhere, and
/// so is the watermark value of a marked cursor.</summary>
public sealed class DataFactsTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-data-facts-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private const string Events =
        "id,email,happened_at,status\n" +
        "1,a@example.com,2026-12-20 08:00:00,ok\n" +
        "2,b@example.com,2026-12-21 09:30:00,ok\n" +
        "3,,2026-12-22 23:59:01,late\n";

    /// <summary>A project reading raw.events (id, email, happened_at, status) through pipeline <c>events</c> into
    /// lake.events. <paramref name="sidecar"/> is the pipeline's config; <paramref name="entityExtra"/> lines go under the
    /// raw.events entity; <paramref name="sql"/> replaces the pipeline's SQL.</summary>
    private string Project(string sidecar, string entityExtra = "", string? sql = null, string sinkWrite = "strategy: replace",
        string sinkExtra = "")
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        Directory.CreateDirectory(Path.Combine(dir, "data"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), "name: facts\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    events:\n" + entityExtra +
            "      read:\n        path: data/events.csv\n        format: csv\n        columns:\n" +
            "          id: bigint\n          email: varchar\n          happened_at: timestamp\n          status: varchar\n" +
            "lake:\n  connector: localfiles\n  root: out\n  entities:\n    events:\n" + sinkExtra +
            $"      write:\n        {sinkWrite}\n        format: csv\n");
        File.WriteAllText(Path.Combine(dir, "data", "events.csv"), Events);
        File.WriteAllText(Path.Combine(dir, "pipelines", "events.sql"), sql ??
            "INSERT INTO {{ sink('lake', 'events') }}\nselect id, email, happened_at, status from {{ source('raw', 'events') }}\n");
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "events.yml"), "pipeline: events\n" + sidecar);
        return dir;
    }

    private static async Task<(HostResult<RunOutcome> Result, string Events, string RunResults, JsonDocument Doc)> RunAsync(
        string dir, RunRequest? request = null)
    {
        var events = new StringWriter();
        var opened = new PzHost().Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        var result = await session.RunAsync(request ?? new RunRequest { All = true },
            new RunObserver(() => new JsonRenderer(events)), CancellationToken.None);
        Assert.True(result.Value?.RunId is not null, string.Join("; ", result.Errors));
        var runResults = File.ReadAllText(Path.Combine(dir, ".pz", "runs", result.Value!.RunId!, "run_results.json"));
        return (result, events.ToString(), runResults, JsonDocument.Parse(runResults));
    }

    private static JsonElement Node(JsonDocument doc, string kind, string? nameContains = null)
    {
        var nodes = doc.RootElement.GetProperty("nodes").EnumerateArray().ToList();
        static string Shown(JsonElement n) =>
            n.TryGetProperty("label", out var l) ? l.GetString()! : n.GetProperty("name").GetString()!;
        var matches = nodes.Where(n => n.GetProperty("kind").GetString() == kind
            && (nameContains is null || Shown(n).Contains(nameContains, StringComparison.Ordinal))).ToList();
        Assert.True(matches.Count == 1,
            $"{kind} {nameContains}: {string.Join(", ", nodes.Select(n => $"{n.GetProperty("kind").GetString()} {Shown(n)}"))}");
        return matches[0];
    }

    [Fact]
    public async Task Every_check_type_reports_what_it_measured_with_its_bound_on_pass_and_on_fail()
    {
        var dir = Project("checks:\n" +
            "  - not_null: { column: email }\n" +
            "  - unique: { column: status }\n" +
            "  - row_count: { min: 10 }\n" +
            "  - accepted_values: { column: status, values: [ok], severity: warn }\n" +
            "  - custom_sql: { name: no_negative_ids, sql: \"select * from staging.events where id < 0\" }\n");

        var (_, events, _, doc) = await RunAsync(dir);

        var notNull = Node(doc, "Check", "not_null").GetProperty("observed");
        Assert.Equal("null_rows", notNull.GetProperty("metric").GetString());
        Assert.Equal(1, notNull.GetProperty("value").GetInt64());
        Assert.Equal(3, notNull.GetProperty("rows").GetInt64());
        Assert.Equal(0, notNull.GetProperty("bound").GetProperty("max").GetInt64());
        Assert.False(notNull.GetProperty("passed").GetBoolean());

        var unique = Node(doc, "Check", "unique").GetProperty("observed");
        Assert.Equal("duplicate_keys", unique.GetProperty("metric").GetString());
        Assert.Equal("keys", unique.GetProperty("unit").GetString());
        Assert.Equal(1, unique.GetProperty("value").GetInt64());

        var rowCount = Node(doc, "Check", "row_count").GetProperty("observed");
        Assert.Equal(3, rowCount.GetProperty("value").GetInt64());
        Assert.Equal(10, rowCount.GetProperty("bound").GetProperty("min").GetInt64());
        Assert.False(rowCount.GetProperty("bound").TryGetProperty("max", out _));
        Assert.False(rowCount.TryGetProperty("rows", out _));

        // A warn check succeeds as a node and still says it did not pass.
        var accepted = Node(doc, "Check", "accepted_values");
        Assert.Equal("success", accepted.GetProperty("status").GetString());
        Assert.Equal("unexpected_rows", accepted.GetProperty("observed").GetProperty("metric").GetString());
        Assert.Equal(1, accepted.GetProperty("observed").GetProperty("value").GetInt64());
        Assert.False(accepted.GetProperty("observed").GetProperty("passed").GetBoolean());

        var custom = Node(doc, "Check", "no_negative_ids").GetProperty("observed");
        Assert.Equal("violating_rows", custom.GetProperty("metric").GetString());
        Assert.Equal(0, custom.GetProperty("value").GetInt64());
        Assert.True(custom.GetProperty("passed").GetBoolean());

        // The event carries the same object.
        Assert.Contains("\"observed\":{\"metric\":\"null_rows\",\"value\":1,\"unit\":\"rows\",\"rows\":3,\"bound\":{\"max\":0},\"passed\":false}",
            events, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_freshness_check_reports_the_newest_value_and_its_age_and_infers_the_sinks_event_time()
    {
        var dir = Project("checks:\n  - freshness: { column: happened_at, max_age: 100000d }\n");

        var (_, events, _, doc) = await RunAsync(dir);

        var observed = Node(doc, "Check", "freshness").GetProperty("observed");
        Assert.Equal("age_seconds", observed.GetProperty("metric").GetString());
        Assert.Equal("2026-12-22T23:59:01.000000Z", observed.GetProperty("latest").GetString());
        Assert.True(observed.GetProperty("value").GetInt64() > 0);
        Assert.Equal(100000L * 86400, observed.GetProperty("bound").GetProperty("max").GetInt64());
        Assert.True(observed.GetProperty("passed").GetBoolean());

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.Equal("happened_at", dataAsOf.GetProperty("column").GetString());
        Assert.Equal("freshness_check", dataAsOf.GetProperty("source").GetString());
        Assert.Equal("2026-12-22T23:59:01.000000Z", dataAsOf.GetProperty("max").GetString());
        Assert.Contains("\"dataAsOf\":{\"column\":\"happened_at\"", events, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_declared_event_time_gives_the_sinks_data_as_of_with_its_row_counts_and_strategy()
    {
        var dir = Project("columns:\n  - { name: happened_at, event_time: true }\n");

        var (_, _, _, doc) = await RunAsync(dir);

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.Equal("declared", dataAsOf.GetProperty("source").GetString());
        Assert.Equal("2026-12-22T23:59:01.000000Z", dataAsOf.GetProperty("max").GetString());
        Assert.Equal(3, dataAsOf.GetProperty("rows").GetInt64());
        Assert.Equal(0, dataAsOf.GetProperty("nulls").GetInt64());
        Assert.Equal("replace", dataAsOf.GetProperty("strategy").GetString());
        Assert.False(dataAsOf.TryGetProperty("masked", out _));
    }

    [Fact]
    public async Task A_declared_column_that_cannot_be_used_says_why()
    {
        var dir = Project("columns:\n  - { name: status, event_time: true }\n");

        var (_, _, _, doc) = await RunAsync(dir);

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.False(dataAsOf.TryGetProperty("max", out _));
        Assert.Contains("not a date or timestamp", dataAsOf.GetProperty("reason").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void Two_event_time_columns_for_one_sink_are_refused()
    {
        var dir = Project("columns:\n  - { name: happened_at, event_time: true }\n",
            sinkExtra: "      columns:\n        - { name: id, event_time: true }\n");

        var opened = new PzHost().Open(dir);
        var compiled = opened.Ok ? opened.Value!.Compile() : null;

        var errors = opened.Ok ? compiled!.Errors : opened.Errors;
        Assert.Contains(errors, e => e.Code == PzErrorCode.IntentInvalid && e.Message.Contains("two event_time columns", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_marked_column_withholds_every_value_fact_but_keeps_the_counts()
    {
        // happened_at is pii on the source entity only: the pipeline and sink do not mark it again.
        var dir = Project("checks:\n  - freshness: { column: happened_at, max_age: 100000d }\n  - not_null: { column: email }\n",
            entityExtra: "      columns:\n        - { name: happened_at, pii: true }\n");

        var (_, events, runResults, doc) = await RunAsync(dir);

        var freshness = Node(doc, "Check", "freshness").GetProperty("observed");
        Assert.Equal("marked", freshness.GetProperty("withheld").GetString());
        Assert.False(freshness.TryGetProperty("latest", out _));
        Assert.False(freshness.TryGetProperty("value", out _));
        Assert.Equal(3, freshness.GetProperty("rows").GetInt64());
        Assert.True(freshness.GetProperty("masked").GetBoolean());

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.Equal("marked", dataAsOf.GetProperty("withheld").GetString());
        Assert.False(dataAsOf.TryGetProperty("max", out _));
        Assert.Equal(3, dataAsOf.GetProperty("rows").GetInt64());

        // Counts stay: a null count is not a value.
        Assert.Equal(1, Node(doc, "Check", "not_null").GetProperty("observed").GetProperty("value").GetInt64());

        foreach (var text in new[] { runResults, events })
        {
            Assert.DoesNotContain("2026-12-22T23:59:01", text, StringComparison.Ordinal);
            Assert.DoesNotContain("2026-12-22 23:59:01", text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task A_hide_columns_policy_rule_withholds_the_value_too()
    {
        var dir = Project("columns:\n  - { name: happened_at, event_time: true }\n");
        File.WriteAllText(Path.Combine(dir, "policy.yml"),
            "version: 1\nenvironments:\n  default:\n    agent:\n      hide_columns: [\"*.happened_at\"]\n");

        var (_, _, _, doc) = await RunAsync(dir);

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.Equal("marked", dataAsOf.GetProperty("withheld").GetString());
        Assert.False(dataAsOf.TryGetProperty("max", out _));
    }

    private const string Incremental =
        "INSERT INTO {{ sink('lake', 'events') }}\n" +
        "select id, email, happened_at, status from {{ source('raw', 'events') }}\n" +
        "where happened_at > {{ watermark('raw', 'events') }}\n";

    [Fact]
    public async Task An_incremental_cursor_is_the_upstream_event_time()
    {
        var dir = Project("", sql: Incremental, sinkWrite: "strategy: append\n        duplicates: accept");

        var (_, _, runResults, doc) = await RunAsync(dir);

        var dataAsOf = Node(doc, "SinkWrite").GetProperty("dataAsOf");
        Assert.Equal("upstream", dataAsOf.GetProperty("source").GetString());
        Assert.Equal("append", dataAsOf.GetProperty("strategy").GetString());
        Assert.Contains("\"value\":\"2026-12-22", runResults, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_marked_cursor_withholds_the_watermark_value_from_the_run_record_but_still_advances_the_store()
    {
        var dir = Project("", entityExtra: "      columns:\n        - { name: happened_at, pii: true }\n",
            sql: Incremental, sinkWrite: "strategy: append\n        duplicates: accept");

        var (_, events, runResults, doc) = await RunAsync(dir);

        var watermark = Node(doc, "SourceLoad").GetProperty("watermark");
        Assert.Equal("happened_at", watermark.GetProperty("cursor").GetString());
        Assert.Equal(JsonValueKind.Null, watermark.GetProperty("value").ValueKind);
        Assert.Equal("marked", watermark.GetProperty("withheld").GetString());
        Assert.DoesNotContain("2026-12-22", runResults, StringComparison.Ordinal);
        Assert.DoesNotContain("2026-12-22", events, StringComparison.Ordinal);

        // The store advanced from the in-memory candidate: a second run with no new rows writes nothing.
        Assert.Contains("2026-12-22", File.ReadAllText(Path.Combine(dir, ".pz", "state", "watermarks.json")), StringComparison.Ordinal);
        var (_, _, _, second) = await RunAsync(dir);
        Assert.Equal(0, Node(second, "SinkWrite").GetProperty("rows").GetInt64());
    }

    [Fact]
    public async Task Log_sql_shows_a_placeholder_for_a_marked_cursors_stored_watermark()
    {
        var dir = Project("", entityExtra: "      columns:\n        - { name: happened_at, pii: true }\n",
            sql: Incremental, sinkWrite: "strategy: append\n        duplicates: accept");
        await RunAsync(dir);

        var (_, events, _, _) = await RunAsync(dir, new RunRequest { All = true, LogSql = true });

        Assert.Contains("watermark withheld", events, StringComparison.Ordinal);
        Assert.DoesNotContain("2026-12-22", events, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_retry_records_a_carried_forward_sinks_data_as_of_under_the_current_marks()
    {
        var dir = Project("columns:\n  - { name: happened_at, event_time: true }\n");
        // A second pipeline that fails at run time, so the run has something to retry while the sink succeeded.
        File.WriteAllText(Path.Combine(dir, "pipelines", "boom.sql"),
            "select cast(status as integer) as n from {{ ref('events') }}\n");
        var (first, _, _, firstDoc) = await RunAsync(dir);
        Assert.Equal(RunExit.NodeFailures, first.Value!.Exit);
        Assert.Equal("2026-12-22T23:59:01.000000Z", Node(firstDoc, "SinkWrite").GetProperty("dataAsOf").GetProperty("max").GetString());

        // The column is marked after the first run: intent, so no node id changes and the sink is carried forward.
        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "events.yml"),
            "pipeline: events\ncolumns:\n  - { name: happened_at, event_time: true, pii: true }\n");
        var opened = new PzHost().Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        var planned = await session.PlanRetryAsync(new RetryOptions(false), CancellationToken.None);
        Assert.True(planned.Ok, string.Join("; ", planned.Errors));
        var events = new StringWriter();
        var retry = await session.RunAsync(new RunRequest { Retry = planned.Value!.Plan },
            new RunObserver(() => new JsonRenderer(events)), CancellationToken.None);
        var runResults = File.ReadAllText(Path.Combine(dir, ".pz", "runs", retry.Value!.RunId!, "run_results.json"));

        var sink = Node(JsonDocument.Parse(runResults), "SinkWrite");
        Assert.Equal("carried_forward", sink.GetProperty("provenance").GetString());
        var dataAsOf = sink.GetProperty("dataAsOf");
        Assert.Equal("marked", dataAsOf.GetProperty("withheld").GetString());
        Assert.True(dataAsOf.GetProperty("masked").GetBoolean());
        Assert.DoesNotContain("2026-12-22T23:59:01", runResults, StringComparison.Ordinal);
        Assert.DoesNotContain("2026-12-22T23:59:01", events.ToString(), StringComparison.Ordinal);
    }
}
