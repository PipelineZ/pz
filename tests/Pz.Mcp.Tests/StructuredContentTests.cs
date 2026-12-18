using System.IO.Pipelines;
using System.Text.Json;
using Json.Schema;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Pz.Host;

namespace Pz.Mcp.Tests;

public sealed class StructuredContentTests
{
    private static async Task<McpClient> Connect(McpServerOptions options)
    {
        Pipe c2s = new(), s2c = new();
        var server = McpServer.Create(
            new StreamServerTransport(c2s.Reader.AsStream(), s2c.Writer.AsStream()), options);
        _ = server.RunAsync();
        return await McpClient.CreateAsync(new StreamClientTransport(c2s.Writer.AsStream(), s2c.Reader.AsStream()));
    }

    // One compiled schema per tool: an embedded contract schema carries an $id, and the library's registry
    // refuses to register the same id twice.
    private static readonly Dictionary<string, JsonSchema> Compiled = [];

    private static bool Conforms(string tool, JsonElement schema, JsonElement instance)
    {
        if (!Compiled.TryGetValue(tool, out var compiled))
        {
            Compiled[tool] = compiled = JsonSchema.FromText(schema.GetRawText());
        }

        return compiled.Evaluate(instance, new EvaluationOptions { OutputFormat = OutputFormat.List }).IsValid;
    }

    // The SDK probe: the structured-content path this release builds on works in the pinned
    // ModelContextProtocol version, for an object return that opts in, over a real client.
    private sealed record Probe(string Name, int Count);

    [Fact]
    public async Task The_pinned_sdk_carries_structured_content_and_an_output_schema_for_an_object_return()
    {
        var tool = McpServerTool.Create(
            () => new Probe("a", 2),
            new McpServerToolCreateOptions { Name = "probe", UseStructuredContent = true });
        await using var client = await Connect(new McpServerOptions { ToolCollection = [tool] });

        var listed = Assert.Single(await client.ListToolsAsync());
        Assert.NotNull(listed.ProtocolTool.OutputSchema);
        var result = await client.CallToolAsync("probe", new Dictionary<string, object?>());
        Assert.NotNull(result.StructuredContent);
        Assert.Equal(2, result.StructuredContent!.Value.GetProperty("count").GetInt32());
    }

    [Fact]
    public async Task Every_tool_advertises_the_envelope_schema_and_answers_structured_content_that_conforms()
    {
        using var p = new TempProject();
        await using var client = await Connect(
            PzMcpServer.CreateOptions(p.Dir, new PzHost(), allowRun: true, allowData: true));

        var tools = await client.ListToolsAsync();
        Assert.True(tools.Count >= 30);
        foreach (var tool in tools)
        {
            var schema = tool.ProtocolTool.OutputSchema;
            Assert.NotNull(schema);
            Assert.Equal("object", schema!.Value.GetProperty("type").GetString());
            Assert.True(schema.Value.GetProperty("properties").TryGetProperty("ok", out _), tool.Name);
        }

        var calls = new (string Tool, Dictionary<string, object?> Args)[]
        {
            ("pz_compile", []), ("pz_plan", []), ("pz_validate", []), ("pz_policy", []),
            ("pz_project_overview", []), ("pz_explain", new() { ["code"] = "0214" }),
            ("pz_lineage", new() { ["node"] = "stg_orders" }),
            ("pz_lineage", new() { ["node"] = "no_such_node" }),
            ("pz_runs", []), ("pz_run_results", []),
        };
        foreach (var (name, args) in calls)
        {
            var result = await client.CallToolAsync(name, args);
            var structured = result.StructuredContent;
            Assert.True(structured is not null, $"{name} answered no structured content");
            var text = Assert.IsType<TextContentBlock>(Assert.Single(result.Content)).Text;
            using var parsed = JsonDocument.Parse(text);
            // Additive: the text is the envelope it always was, and the structured copy is that same document.
            Assert.Equal(parsed.RootElement.GetRawText(), structured!.Value.GetRawText());
            var schema = tools.Single(t => t.Name == name).ProtocolTool.OutputSchema!.Value;
            Assert.True(Conforms(name, schema, structured.Value), $"{name}: {text}");
        }
    }
}
