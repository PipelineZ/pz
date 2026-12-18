using System.Buffers;
using System.Text;
using System.Text.Json;
using Json.Schema;

namespace Pz.Contracts.Tests;

public sealed class WireShapeTests
{
    private static string Fixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", name));

    // GetOrAdd may run its factory twice under contention, and JsonSchema.FromText registers the $id globally and
    // refuses a second registration; the Lazy makes each schema build once across parallel test classes.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Lazy<JsonSchema>> Schemas = new();

    internal static void AssertValid(string schemaName, string json)
    {
        var schema = Schemas.GetOrAdd(schemaName, n => new Lazy<JsonSchema>(() => JsonSchema.FromText(ContractSchemas.Get(n)))).Value;
        using var document = JsonDocument.Parse(json);
        var result = schema.Evaluate(document.RootElement, new EvaluationOptions { OutputFormat = OutputFormat.List });
        Assert.True(result.IsValid, $"{schemaName} schema rejected the document: {json}");
    }

    [Fact]
    public void Run_results_round_trip_to_identical_bytes_and_keep_unknown_keys()
    {
        var original = Fixture("run_results.rich.json");
        var results = RunResultsJson.Read(original);

        Assert.Equal(original, Encoding.UTF8.GetString(RunResultsJson.Write(results)));
        Assert.Equal("test", results.Command);
        Assert.Equal(4, results.Nodes.Count);
        Assert.Equal("kept", results.Extra!["futureRootKey"].GetString());
        Assert.True(results.Nodes[3].Extra!.ContainsKey("futureNodeKey"));
        Assert.Equal("9f8e7d", results.Nodes[3].Error!.Fingerprint);
        Assert.Equal("reused", results.Nodes[0].Provenance);
        Assert.Equal(12.5, results.Nodes[0].Remote!.Cost!.Units);
        Assert.Null(results.Nodes[1].Error);
        AssertValid("run_results", original);
    }

    [Fact]
    public void A_running_snapshot_with_no_optional_keys_round_trips()
    {
        const string json =
            "{\"version\":1,\"runId\":\"r\",\"status\":\"running\",\"startedAt\":\"2026-01-01T00:00:00.000Z\",\"nodes\":[]}";
        Assert.Equal(json, Encoding.UTF8.GetString(RunResultsJson.Write(RunResultsJson.Read(json))));
        AssertValid("run_results", json);
    }

    [Fact]
    public void The_manifest_file_today_reads_and_validates()
    {
        var text = Fixture("manifest.today.json");
        var manifest = ManifestJson.Read(text);

        Assert.Equal("demo", manifest.Project);
        Assert.Equal("pz", manifest.GeneratedBy);
        Assert.Equal(["n1"], manifest.Nodes[1].DependsOn);
        Assert.Equal(["nightly"], manifest.Nodes[1].Tags);
        Assert.Equal("pipelines/daily.sql", manifest.Nodes[1].File);
        Assert.Null(manifest.Connections);
        AssertValid("manifest", text);
    }

    [Fact]
    public void A_v2_manifest_validates_reads_and_round_trips_byte_for_byte()
    {
        var text = Fixture("manifest.v2.json").TrimEnd('\n');
        var manifest = ManifestJson.Read(text);

        AssertValid("manifest", text);
        Assert.Equal("a", manifest.Nodes[0].Options!["nested"]!["list"]![0]!.GetValue<string>());
        Assert.Equal(false, manifest.Nodes[0].OutputSchema![0].Nullable);
        Assert.Null(manifest.Nodes[0].OutputSchema![1].Nullable);
        Assert.Equal(2, manifest.Connections![0].Entities![0].ColumnCount);
        Assert.Equal("Pz.Connector.Postgres", manifest.Connectors![0].Id);
        Assert.True(manifest.LockFile!.Present);
        Assert.Equal("s1", manifest.CdcDatasets![0].Slot);
        Assert.Equal(text, Encoding.UTF8.GetString(ManifestJson.Write(manifest)));
    }

    [Fact]
    public void Every_event_line_parses_to_an_envelope_that_keeps_the_raw_line()
    {
        var lines = Fixture("events.ndjson").Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal(4, lines.Length);
        foreach (var line in lines)
        {
            var parsed = RunEventLine.Parse(line);
            Assert.Equal(line, parsed.Raw.GetRawText());
            Assert.Equal("r1", parsed.RunId);
            AssertValid("run_event", line);
        }

        var completed = RunEventLine.Parse(lines[2]);
        Assert.Equal("node_completed", completed.Event);
        Assert.Equal("n1", completed.NodeId);
        Assert.Equal(10, completed.Raw.GetProperty("rows").GetInt64());
        Assert.Null(RunEventLine.Parse(lines[0]).NodeId);
        Assert.Throws<JsonException>(() => RunEventLine.Parse("{\"event\":\"x\"}"));
    }

    [Fact]
    public void Connector_listing_writes_the_cli_shape_and_reads_back()
    {
        var rows = new[]
        {
            new ConnectorListing("postgres", "pz (builtin)", "1.0.0", true, null, "native+universal", "universal",
                ["NativeScan", "Pushdown"]),
            new ConnectorListing("kafka", "Pz.Connector.Kafka", "0.2.0", false, new ConnectorSdk("pz-sdk", "0.22.1"),
                null, "universal", []),
        };
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            ConnectorListingJson.WriteConnectors(json, rows);
            json.WriteEndObject();
        }

        var text = Encoding.UTF8.GetString(buffer.WrittenSpan);
        Assert.Equal(
            "{\"connectors\":[{\"name\":\"postgres\",\"package\":\"pz (builtin)\",\"version\":\"1.0.0\",\"builtin\":true,"
            + "\"sdk\":null,\"capabilities\":[\"NativeScan\",\"Pushdown\"],\"tiers\":{\"source\":\"native\\u002Buniversal\","
            + "\"sink\":\"universal\"}},{\"name\":\"kafka\",\"package\":\"Pz.Connector.Kafka\",\"version\":\"0.2.0\","
            + "\"builtin\":false,\"sdk\":\"pz-sdk 0.22.1\",\"capabilities\":[],\"tiers\":{\"sink\":\"universal\"}}]}",
            text);
        AssertValid("connector_listing", text);
        var back = ConnectorListingJson.Read(buffer.WrittenSpan);
        Assert.Equal(["postgres", "kafka"], back.Select(r => r.Name));
        Assert.Equal(["NativeScan", "Pushdown"], back[0].Capabilities);
        Assert.Null(back[0].Sdk);
        Assert.Equal(new ConnectorSdk("pz-sdk", "0.22.1"), back[1].Sdk);
        Assert.Equal(("native+universal", "universal"), (back[0].SourceTier, back[0].SinkTier));
        Assert.Null(back[1].SourceTier);
    }

    [Fact]
    public void State_view_round_trips_through_its_writer_and_reader()
    {
        var view = new StateView
        {
            Watermarks = new StateSection<WatermarkEntry>
            {
                Entries = [new WatermarkEntry { Key = "pg.orders", Cursor = "id", Type = "Int64", Value = "9", RunId = "r1" }],
            },
            SyncState = new StateSection<SyncStateEntry> { Corrupt = true },
            SchemaBaselines = new StateSection<SchemaBaselineEntry>
            {
                Entries =
                [
                    new SchemaBaselineEntry
                    {
                        Key = "pg.orders", HintsHash = "ab", RunId = "r1",
                        Columns = [new NodeColumn { Name = "id", Type = "BIGINT" }],
                    },
                ],
            },
            LatestRun = new StateLatestRun
            {
                RunId = "r1", Status = "success", Command = "run",
                NodeCounts = new Dictionary<string, int> { ["failed"] = 1, ["success"] = 2 },
            },
        };
        var envelope = Envelope.Ok(json => StateJson.WriteResult(json, view));

        Assert.Equal(view.Watermarks.Entries, StateJson.Read(Encoding.UTF8.GetBytes(envelope)).Watermarks.Entries);
        var back = StateJson.Read(Encoding.UTF8.GetBytes(envelope));
        Assert.True(back.SyncState.Corrupt);
        Assert.Equal("BIGINT", back.SchemaBaselines.Entries[0].Columns[0].Type);
        Assert.Equal(2, back.LatestRun!.NodeCounts["success"]);
        AssertValid("envelope", envelope);
    }

    [Fact]
    public void Envelope_and_diagnostic_output_validate_against_their_schemas()
    {
        var diagnostics = new[] { new Diagnostic("PZ0101", "bad", "project.yml", 3, "fix it") };
        var envelope = Envelope.Errors(diagnostics);
        AssertValid("envelope", envelope);
        using var document = JsonDocument.Parse(envelope);
        AssertValid("diagnostic", document.RootElement.GetProperty("errors")[0].GetRawText());
    }

    [Fact]
    public void Every_named_schema_loads_and_declares_its_own_id()
    {
        foreach (var name in ContractSchemas.Names)
        {
            using var document = JsonDocument.Parse(ContractSchemas.Get(name));
            Assert.Equal($"https://pipelinez.dev/schemas/{name}/v1.json", document.RootElement.GetProperty("$id").GetString());
        }

        Assert.Throws<ArgumentException>(() => ContractSchemas.Get("nope"));
    }

    [Fact]
    public void The_effects_schema_accepts_a_plan_result_and_rejects_a_bad_hash()
    {
        var hash = EffectsHasher.Hash([new ChangeEffectItem { Kind = "sink_write", NodeId = "a", Target = "lake/o", Strategy = "replace" }]);
        AssertValid("effects", $"{{\"effects\":[{{\"kind\":\"sink_write\",\"node_id\":\"a\",\"target\":\"lake/o\",\"strategy\":\"replace\"}}],\"effects_hash\":\"{hash}\"," +
            "\"policy\":[{\"verdict\":\"needs_approval\",\"code\":\"PZ0623\",\"subject\":\"replace\",\"rule\":\"prod/agent approval: replace\",\"next_step\":\"approve\"}]}");
        Assert.ThrowsAny<Xunit.Sdk.XunitException>(() => AssertValid("effects", "{\"effects\":[],\"effects_hash\":\"md5:1\"}"));
    }
}
