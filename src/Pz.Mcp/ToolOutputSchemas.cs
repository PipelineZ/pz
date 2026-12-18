using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Pz.Contracts;

namespace Pz.Mcp;

/// <summary>The output schema every pz tool advertises. Every tool answers the one envelope
/// (<c>envelope.schema.json</c> in Pz.Contracts, the single schema source for MCP, px and agents), so a tool's
/// schema is that document with its <c>result</c> narrowed to what the tool writes: a Contracts shape embedded
/// whole where the result IS one (<c>pz_lineage</c>), or the stable keys of the result where it is bespoke.
/// A tool with no entry keeps <c>result</c> as a plain object; narrowing it later only adds constraints a client
/// can rely on, never removes a key the envelope contract already promises.</summary>
internal static class ToolOutputSchemas
{
    private const string NodesResult = """
        {"type":"object","required":["nodes"],"properties":{"nodes":{"type":"array","items":{"type":"object",
        "required":["id","name","kind"],"properties":{"id":{"type":"string"},"name":{"type":"string"},"kind":{"type":"string"}}}},
        "notices":{"type":"array","items":{"type":"string"}},"warnings":{"type":"array","items":{"type":"object"}}}}
        """;

    private static readonly Dictionary<string, string> BespokeResults = new(StringComparer.Ordinal)
    {
        ["pz_compile"] = NodesResult,
        ["pz_plan"] = """
            {"type":"object","required":["nodes","memory_budget_bytes"],"properties":{"nodes":{"type":"array","items":{"type":"object",
            "required":["node","strategy","reason"],"properties":{"node":{"type":"string"},"strategy":{"type":"string"},"reason":{"type":"string"}}}},
            "memory_budget_bytes":{"type":"integer"},"effects_hash":{"type":"string"},"effects":{"type":"array","items":{"type":"object"}},
            "notices":{"type":"array","items":{"type":"string"}},"warnings":{"type":"array","items":{"type":"object"}}}}
            """,
        ["pz_validate"] = """
            {"type":"object","required":["pipelines","connections_checked","undeclared_datasets"],"properties":{
            "pipelines":{"type":"integer"},"connections_checked":{"type":"integer"},
            "undeclared_datasets":{"type":"array","items":{"type":"string"}}}}
            """,
    };

    /// <summary>Tools whose <c>result</c> is, whole, a shape Pz.Contracts publishes a schema for.</summary>
    private static readonly Dictionary<string, string> ContractResults = new(StringComparer.Ordinal)
    {
        ["pz_lineage"] = "lineage",
    };

    private static readonly Dictionary<string, JsonElement> Cache = new(StringComparer.Ordinal);

    /// <summary>The schema for <paramref name="toolName"/>, as the JSON element the protocol's <c>outputSchema</c> carries.</summary>
    internal static JsonElement For(string toolName)
    {
        lock (Cache)
        {
            if (Cache.TryGetValue(toolName, out var cached)) { return cached; }
            var built = Build(toolName);
            Cache[toolName] = built;
            return built;
        }
    }

    private static JsonElement Build(string toolName)
    {
        var schema = JsonNode.Parse(ContractSchemas.Get("envelope"))!.AsObject();
        schema.Remove("$id");
        schema["title"] = $"{toolName} result";
        JsonNode? result = null;
        if (ContractResults.TryGetValue(toolName, out var contract))
        {
            var embedded = JsonNode.Parse(ContractSchemas.Get(contract))!.AsObject();
            embedded.Remove("$schema");
            result = embedded;
        }
        else if (BespokeResults.TryGetValue(toolName, out var text))
        {
            result = JsonNode.Parse(text);
        }

        if (result is not null) { schema["properties"]!.AsObject()["result"] = result; }
        return JsonSerializer.SerializeToElement(schema, SchemaJsonContext.Default.JsonNode);
    }
}

[JsonSerializable(typeof(JsonNode))]
internal sealed partial class SchemaJsonContext : JsonSerializerContext;
