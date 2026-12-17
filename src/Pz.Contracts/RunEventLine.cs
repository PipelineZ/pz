using System.Text.Json;

namespace Pz.Contracts;

/// <summary>One line of the <c>--log-format json</c> NDJSON stream, read at the envelope level: the three
/// fields every event shares plus the node id when the event has one. <see cref="Raw"/> is the whole object, so
/// a consumer reads the event-specific fields it knows (the stream's field list is append-only, see
/// <c>docs/events.md</c>) and ignores the rest. The typed event hierarchy stays with the engine.</summary>
public sealed record RunEventLine(string Event, string At, string RunId, string? NodeId, JsonElement Raw)
{
    /// <summary>Parses one NDJSON line. Throws <see cref="JsonException"/> when it is not an object carrying
    /// <c>event</c>, <c>at</c> and <c>runId</c> strings.</summary>
    public static RunEventLine Parse(string line)
    {
        using var document = JsonDocument.Parse(line);
        return From(document.RootElement.Clone());
    }

    /// <summary>The same read over a parsed element the caller owns.</summary>
    public static RunEventLine From(JsonElement root)
    {
        if (root.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException("an event line must be a JSON object");
        }

        return new RunEventLine(
            Required(root, "event"), Required(root, "at"), Required(root, "runId"),
            root.TryGetProperty("nodeId", out var node) && node.ValueKind == JsonValueKind.String
                ? node.GetString()
                : null,
            root);
    }

    private static string Required(JsonElement root, string name) =>
        root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String
            ? value.GetString()!
            : throw new JsonException($"an event line must carry a string '{name}'");
}
