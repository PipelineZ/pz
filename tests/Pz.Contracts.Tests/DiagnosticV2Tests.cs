using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class DiagnosticV2Tests
{
    private static string Errors(params Diagnostic[] errors)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            DiagnosticsJson.WriteErrors(json, errors);
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    [Fact]
    public void A_diagnostic_with_no_v2_member_has_the_bytes_it_always_had()
    {
        Assert.Equal(
            "{\"errors\":[{\"code\":\"PZ0101\",\"message\":\"m\",\"file\":\"connections.yml\",\"line\":3,\"next_step\":\"h\"}]}",
            Errors(new Diagnostic("PZ0101", "m", "connections.yml", 3, "h")));
    }

    [Fact]
    public void V2_members_follow_next_step_in_a_fixed_order()
    {
        var range = new DiagnosticRange(new DiagnosticPosition(2, 3), new DiagnosticPosition(2, 9));
        var diagnostic = new Diagnostic("PZ0341", "m", "pipelines/a.sql", null, "h")
        {
            Location = new DiagnosticLocation("pipelines/a.sql", range),
            NodeId = "abc",
            Related = [new DiagnosticRelated("connections.yml", range, "the block")],
            Params = new Dictionary<string, string> { ["b"] = "2", ["a"] = "1" },
            Fingerprint = "fp1:0123456789abcdef",
            Fixes =
            [
                new DiagnosticFix("Drop it", [new DiagnosticEdit("pipelines/a.sql", range, "")]),
                new DiagnosticFix("Create it", [new DiagnosticEdit("pipelines/new.sql", null, "select 1\n")]),
            ],
        };

        const string rangeJson = "\"range\":{\"start\":{\"line\":2,\"col\":3},\"end\":{\"line\":2,\"col\":9}}";
        Assert.Equal(
            "{\"errors\":[{\"code\":\"PZ0341\",\"message\":\"m\",\"file\":\"pipelines/a.sql\",\"next_step\":\"h\"," +
            $"\"location\":{{\"file\":\"pipelines/a.sql\",{rangeJson}}}," +
            "\"nodeId\":\"abc\"," +
            $"\"related\":[{{\"file\":\"connections.yml\",{rangeJson},\"message\":\"the block\"}}]," +
            "\"params\":{\"a\":\"1\",\"b\":\"2\"}," +
            "\"fingerprint\":\"fp1:0123456789abcdef\"," +
            $"\"fixes\":[{{\"title\":\"Drop it\",\"edits\":[{{\"file\":\"pipelines/a.sql\",{rangeJson},\"newText\":\"\"}}]}}," +
            "{\"title\":\"Create it\",\"edits\":[{\"file\":\"pipelines/new.sql\",\"newText\":\"select 1\\n\"}]}]}]}",
            Errors(diagnostic));
    }

    [Fact]
    public void The_failure_fingerprint_is_the_one_a_consumer_stores()
    {
        // SHA-256 of "v1|PZ0501|duckdb:binder|Pipeline|-" and "v1|PZ0300|check|Check|postgres".
        Assert.Equal("fp1:e3ba9baff7a74844", Fingerprint.ForFailure("PZ0501", "duckdb:binder", "Pipeline", null));
        Assert.Equal("fp1:29b50070590bdef0", Fingerprint.ForFailure("PZ0300", "check", "Check", "postgres"));
    }

    [Fact]
    public void The_diagnostic_fingerprint_hashes_code_kind_connector_and_sorted_params_but_not_the_message()
    {
        // SHA-256 of "PZ0341\n-\n-\nconnection=lake\ndirection=write\nentity=out\npipeline=a".
        var parameters = new Dictionary<string, string>
        {
            ["pipeline"] = "a", ["entity"] = "out", ["connection"] = "lake", ["direction"] = "write",
        };

        Assert.Equal("fp1:d47256762bd78942", Fingerprint.ForDiagnostic("PZ0341", null, null, parameters));
        Assert.NotEqual(Fingerprint.ForDiagnostic("PZ0341", null, null, parameters),
            Fingerprint.ForDiagnostic("PZ0341", "Pipeline", null, parameters));
    }

    [Fact]
    public void The_published_schema_describes_the_v2_members()
    {
        var schema = ContractSchemas.Get("diagnostic");

        foreach (var member in new[] { "location", "nodeId", "related", "params", "fingerprint", "fixes", "newText" })
        {
            Assert.Contains($"\"{member}\"", schema, StringComparison.Ordinal);
        }
    }
}
