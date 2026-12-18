using System.Text;
using System.Text.Json;

namespace Pz.Contracts.Tests;

public sealed class RunMetadataTests
{
    private static RunMetadataInput Input() => new(
        new RunResults
        {
            RunId = "r1",
            Status = "success",
            StartedAt = "2026-01-01T00:00:00.000Z",
            Nodes =
            [
                new RunNodeResult
                {
                    Id = "n1", Kind = "Pipeline", Name = "stg_orders", Status = "success",
                    Profile = new NodeProfile
                    {
                        Mode = NodeProfile.ModeBasic, RowCount = 12,
                        Columns = [new NodeProfileColumn { Name = "id", Type = "BIGINT", NullCount = 0 }],
                    },
                },
            ],
        },
        new Manifest
        {
            Project = "shop",
            Nodes =
            [
                new ManifestNode
                {
                    Id = "n1", Kind = "Pipeline", Name = "stg_orders", Owner = "sales",
                    OutputSchema = [new ManifestColumn { Name = "id", Type = "BIGINT", Pii = false }],
                },
                new ManifestNode { Id = "n2", Kind = "SinkWrite", Name = "out.orders" },
            ],
        },
        [new Diagnostic("PZ0401", "bad sql", "pipelines/x.sql", 3, "fix it")]);

    [Fact]
    public void The_document_validates_against_its_schema_is_byte_stable_and_carries_no_rows()
    {
        var bytes = RunMetadataJson.Write(Input());
        var text = Encoding.UTF8.GetString(bytes);

        WireShapeTests.AssertValid("run_metadata", text);
        Assert.Equal(bytes, RunMetadataJson.Write(Input()));
        Assert.EndsWith("\n", text, StringComparison.Ordinal);

        using var document = JsonDocument.Parse(text);
        var nodes = document.RootElement.GetProperty("nodes");
        Assert.Equal(2, nodes.GetArrayLength());
        Assert.Equal(12, nodes[0].GetProperty("profile").GetProperty("rowCount").GetInt64());
        Assert.Equal("success", nodes[0].GetProperty("status").GetString());
        // A node the run did not reach has no status; schema and lineage still describe it.
        Assert.False(nodes[1].TryGetProperty("status", out _));
        foreach (var forbidden in new[] { "\"sample\"", "\"rows\":[" })
        {
            Assert.DoesNotContain(forbidden, text, StringComparison.Ordinal);
        }
    }
}
