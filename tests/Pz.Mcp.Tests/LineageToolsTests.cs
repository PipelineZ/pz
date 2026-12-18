using System.Text.Json;
using Pz.Contracts;
using Pz.Host;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

public sealed class LineageToolsTests
{
    private static JsonDocument Parse(string envelope) => JsonDocument.Parse(envelope);

    [Fact]
    public async Task A_pipeline_upstream_names_its_source_columns_and_validates_against_the_lineage_schema()
    {
        using var p = new TempProject();

        var envelope = await LineageTools.LineageAsync(p.Dir, new PzHost(), "stg_orders", null, null, null, CancellationToken.None);

        using var doc = Parse(envelope);
        Assert.True(doc.RootElement.GetProperty("ok").GetBoolean(), envelope);
        var result = doc.RootElement.GetProperty("result");
        Assert.Equal("upstream", result.GetProperty("direction").GetString());
        var edges = result.GetProperty("edges").EnumerateArray().ToList();
        Assert.Equal(["amount", "id"], edges.Select(e => e.GetProperty("fromColumn").GetString()!).Order(StringComparer.Ordinal));
        Assert.All(edges, e => Assert.Equal("direct", e.GetProperty("class").GetString()));
        Assert.Contains(result.GetProperty("nodes").EnumerateArray(), n => n.GetProperty("name").GetString() == "raw.orders");
        Assert.Equal(JsonValueKind.Array, result.GetProperty("notices").ValueKind);
    }

    [Fact]
    public async Task A_column_defaults_to_both_directions_and_walks_through_the_sink()
    {
        using var p = new TempProject();

        var envelope = await LineageTools.LineageAsync(p.Dir, new PzHost(), "stg_orders", "amount", null, null, CancellationToken.None);

        using var doc = Parse(envelope);
        var result = doc.RootElement.GetProperty("result");
        Assert.Equal("both", result.GetProperty("direction").GetString());
        Assert.Equal("amount", result.GetProperty("column").GetString());
        var names = result.GetProperty("nodes").EnumerateArray().Select(n => n.GetProperty("name").GetString()).ToList();
        Assert.Contains("raw.orders", names);
        Assert.Contains("orders_out", names);
        Assert.Contains("out.orders_out", names);
    }

    [Fact]
    public async Task An_unknown_node_a_bad_direction_and_a_bad_depth_are_coded_errors()
    {
        using var p = new TempProject();
        var host = new PzHost();

        using var node = Parse(await LineageTools.LineageAsync(p.Dir, host, "stg_ordrs", null, null, null, CancellationToken.None));
        Assert.False(node.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0630", node.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());

        using var direction = Parse(await LineageTools.LineageAsync(p.Dir, host, "stg_orders", null, "sideways", null, CancellationToken.None));
        Assert.Equal("PZ0632", direction.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());

        using var depth = Parse(await LineageTools.LineageAsync(p.Dir, host, "stg_orders", null, null, 0, CancellationToken.None));
        Assert.Equal("PZ0632", depth.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }

    [Fact]
    public async Task The_cli_json_envelope_is_the_tool_envelope()
    {
        using var p = new TempProject();
        var host = new PzHost();

        var tool = await LineageTools.LineageAsync(p.Dir, host, "orders_out", null, "upstream", 1, CancellationToken.None);
        var cli = CliJson.Lineage(await host.LineageAsync(p.Dir, new LineageQuery("orders_out", LineageDirection.Upstream, 1)));

        Assert.Equal(tool, cli);
    }
}
