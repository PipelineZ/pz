using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>What <c>pz state show --json</c> and the MCP <c>pz_state</c> tool report: the keyed state a project
/// holds, each section flagged when its file could not be read.</summary>
public sealed record StateView
{
    [JsonPropertyName("watermarks")] public StateSection<WatermarkEntry> Watermarks { get; init; } = new();
    [JsonPropertyName("sync_state")] public StateSection<SyncStateEntry> SyncState { get; init; } = new();
    [JsonPropertyName("schema_baselines")] public StateSection<SchemaBaselineEntry> SchemaBaselines { get; init; } = new();
    [JsonPropertyName("latest_run")] public StateLatestRun? LatestRun { get; init; }
}

public sealed record StateSection<T>
{
    [JsonPropertyName("corrupt")] public bool Corrupt { get; init; }
    [JsonPropertyName("entries")] public IReadOnlyList<T> Entries { get; init; } = [];
}

public sealed record WatermarkEntry
{
    [JsonPropertyName("key")] public string Key { get; init; } = "";
    [JsonPropertyName("cursor")] public string Cursor { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    /// <summary>Written as an explicit <c>null</c> when <see cref="Withheld"/> is set.</summary>
    [JsonPropertyName("value")] public string? Value { get; init; } = "";
    [JsonPropertyName("run_id")] public string RunId { get; init; } = "";
    /// <summary><c>marked</c> when the reader may not see the value: an AI actor while the project marks or hides any
    /// column, or does not compile.</summary>
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
}

public sealed record SyncStateEntry
{
    [JsonPropertyName("key")] public string Key { get; init; } = "";
    [JsonPropertyName("token")] public string Token { get; init; } = "";
    [JsonPropertyName("run_id")] public string RunId { get; init; } = "";
}

public sealed record SchemaBaselineEntry
{
    [JsonPropertyName("key")] public string Key { get; init; } = "";
    [JsonPropertyName("hints_hash")] public string HintsHash { get; init; } = "";
    [JsonPropertyName("run_id")] public string RunId { get; init; } = "";
    [JsonPropertyName("columns")] public IReadOnlyList<NodeColumn> Columns { get; init; } = [];
}

/// <summary>The newest run, as <c>run_id</c>, <c>status</c>, <c>command</c> (when known) and the count of nodes
/// per status, ordered by status name.</summary>
public sealed record StateLatestRun
{
    [JsonPropertyName("run_id")] public string RunId { get; init; } = "";
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("command")] public string? Command { get; init; }
    [JsonPropertyName("node_counts")] public Dictionary<string, int> NodeCounts { get; init; } = [];
}

/// <summary>The one writer of the state view, shared by <c>pz state show --json</c> and the MCP tool.</summary>
public static class StateJson
{
    /// <summary>Writes the <c>result</c> object of the state envelope.</summary>
    public static void WriteResult(Utf8JsonWriter json, StateView view)
    {
        json.WriteStartObject("result");

        json.WriteStartObject("watermarks");
        json.WriteBoolean("corrupt", view.Watermarks.Corrupt);
        json.WriteStartArray("entries");
        foreach (var e in view.Watermarks.Entries)
        {
            json.WriteStartObject();
            json.WriteString("key", e.Key);
            json.WriteString("cursor", e.Cursor);
            json.WriteString("type", e.Type);
            if (e.Withheld is null) { json.WriteString("value", e.Value); } else { json.WriteNull("value"); }
            json.WriteString("run_id", e.RunId);
            if (e.Withheld is { } withheld) { json.WriteString("withheld", withheld); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();

        json.WriteStartObject("sync_state");
        json.WriteBoolean("corrupt", view.SyncState.Corrupt);
        json.WriteStartArray("entries");
        foreach (var e in view.SyncState.Entries)
        {
            json.WriteStartObject();
            json.WriteString("key", e.Key);
            json.WriteString("token", e.Token);
            json.WriteString("run_id", e.RunId);
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();

        json.WriteStartObject("schema_baselines");
        json.WriteBoolean("corrupt", view.SchemaBaselines.Corrupt);
        json.WriteStartArray("entries");
        foreach (var e in view.SchemaBaselines.Entries)
        {
            json.WriteStartObject();
            json.WriteString("key", e.Key);
            json.WriteString("hints_hash", e.HintsHash);
            json.WriteString("run_id", e.RunId);
            json.WriteStartArray("columns");
            foreach (var col in e.Columns)
            {
                json.WriteStartObject();
                json.WriteString("name", col.Name);
                json.WriteString("type", col.Type);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();

        if (view.LatestRun is { } run)
        {
            json.WriteStartObject("latest_run");
            json.WriteString("run_id", run.RunId);
            json.WriteString("status", run.Status);
            if (run.Command is { } command)
            {
                json.WriteString("command", command);
            }

            json.WriteStartObject("node_counts");
            foreach (var (status, count) in run.NodeCounts)
            {
                json.WriteNumber(status, count);
            }

            json.WriteEndObject();
            json.WriteEndObject();
        }
        else
        {
            json.WriteNull("latest_run");
        }

        json.WriteEndObject();
    }

    /// <summary>Reads the view out of a state envelope (or a bare <c>result</c> object).</summary>
    public static StateView Read(ReadOnlySpan<byte> utf8Json)
    {
        using var document = JsonDocument.Parse(utf8Json.ToArray());
        var root = document.RootElement;
        if (root.TryGetProperty("result", out var result))
        {
            root = result;
        }

        return root.Deserialize(PzContractsJsonContext.Default.StateView)
            ?? throw new JsonException("the state document is empty");
    }
}

/// <summary>One entry of the error catalog, as <c>pz explain</c> and the MCP <c>pz_explain</c> tool report it.</summary>
public sealed record ExplainEntry(string Code, string Name, string Area, string Description)
{
    /// <summary>What to do about it, for the person who hit it.</summary>
    public string? Fix { get; init; }

    /// <summary><c>yes</c> (running again with no change can succeed), <c>no</c> (change something first) or
    /// <c>depends</c> (the code covers both; a run failure's own <c>retryable</c> says which).</summary>
    public string? Retryable { get; init; }

    /// <summary>The code's page on the docs site.</summary>
    public string? DocsUrl { get; init; }

    /// <summary>Writes the fields into the open object: the four original ones, then <c>fix</c>, <c>retryable</c> and
    /// <c>docsUrl</c> when set.</summary>
    public void WriteFields(Utf8JsonWriter json)
    {
        json.WriteString("code", Code);
        json.WriteString("name", Name);
        json.WriteString("area", Area);
        json.WriteString("description", Description);
        if (Fix is { } fix) { json.WriteString("fix", fix); }
        if (Retryable is { } retryable) { json.WriteString("retryable", retryable); }
        if (DocsUrl is { } docsUrl) { json.WriteString("docsUrl", docsUrl); }
    }
}
