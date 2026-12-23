using System.Buffers;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>The source-generated reader's metadata: no reflection anywhere, so it is safe under Native AOT and
/// trimming. Unknown members are skipped (or kept in an <c>Extra</c> bag) so a newer writer never breaks a reader.
/// Only reading goes through this context; every writer in this assembly is hand-written for a fixed field order.</summary>
[JsonSourceGenerationOptions(
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(RunResults))]
[JsonSerializable(typeof(RunDiagnostic))]
[JsonSerializable(typeof(NodeProfile))]
[JsonSerializable(typeof(CheckObserved))]
[JsonSerializable(typeof(DataAsOf))]
[JsonSerializable(typeof(Manifest))]
[JsonSerializable(typeof(StateView))]
[JsonSerializable(typeof(ChangeReport))]
[JsonSerializable(typeof(IReadOnlyList<ManifestColumn>))]
[JsonSerializable(typeof(NodeLineage))]
internal sealed partial class PzContractsJsonContext : JsonSerializerContext;

/// <summary>Reads and writes <c>run_results.json</c>. The writer reproduces the engine's bytes exactly (compact,
/// fixed key order, no trailing newline, optional keys omitted), so
/// <c>Write(Read(bytes))</c> equals <c>bytes</c> for any file the engine wrote.</summary>
public static class RunResultsJson
{
    /// <summary>Throws <see cref="JsonException"/> on malformed input.</summary>
    public static RunResults Read(ReadOnlySpan<byte> utf8Json) =>
        JsonSerializer.Deserialize(utf8Json, PzContractsJsonContext.Default.RunResults)
            ?? throw new JsonException("run_results.json is empty");

    public static RunResults Read(string json) =>
        JsonSerializer.Deserialize(json, PzContractsJsonContext.Default.RunResults)
            ?? throw new JsonException("run_results.json is empty");

    public static byte[] Write(RunResults results)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            Write(json, results);
        }

        return buffer.WrittenSpan.ToArray();
    }

    public static void Write(Utf8JsonWriter json, RunResults results)
    {
        json.WriteStartObject();
        json.WriteNumber("version", results.Version);
        json.WriteString("runId", results.RunId);
        if (results.Command is { } command) { json.WriteString("command", command); }
        json.WriteString("status", results.Status);
        if (results.StartedAt is { } startedAt) { json.WriteString("startedAt", startedAt); }
        if (results.FinishedAt is { } finishedAt) { json.WriteString("finishedAt", finishedAt); }
        if (results.Phases is { } phases) { WritePhases(json, phases); }
        if (results.Extensions is { Count: > 0 } extensions)
        {
            json.WriteStartArray("extensions");
            foreach (var e in extensions)
            {
                json.WriteStartObject();
                json.WriteString("name", e.Name);
                json.WriteString("version", e.Version);
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        json.WriteStartArray("nodes");
        foreach (var node in results.Nodes)
        {
            WriteNode(json, node);
        }

        json.WriteEndArray();
        if (results.FailedNode is { } failedNode) { json.WriteString("failedNode", failedNode); }
        if (results.FirstError is { } firstError) { WriteDiagnostic(json, "firstError", firstError); }
        WriteExtra(json, results.Extra);
        json.WriteEndObject();
    }

    /// <summary>A run diagnostic through the one diagnostic writer, with the members a newer writer added kept.</summary>
    private static void WriteDiagnostic(Utf8JsonWriter json, string name, RunDiagnostic diagnostic)
    {
        json.WritePropertyName(name);
        DiagnosticsJson.WriteError(json, diagnostic.ToDiagnostic(), diagnostic.Extra);
    }

    private static void WritePhases(Utf8JsonWriter json, RunPhases p)
    {
        json.WriteStartObject("phases");
        Optional(json, "loadMs", p.LoadMs);
        Optional(json, "compileMs", p.CompileMs);
        Optional(json, "validateMs", p.ValidateMs);
        Optional(json, "restoreCheckMs", p.RestoreCheckMs);
        Optional(json, "planMs", p.PlanMs);
        Optional(json, "executeMs", p.ExecuteMs);
        Optional(json, "finalizeMs", p.FinalizeMs);
        json.WriteEndObject();
    }

    private static void WriteNode(Utf8JsonWriter json, RunNodeResult node)
    {
        json.WriteStartObject();
        json.WriteString("id", node.Id);
        json.WriteString("kind", node.Kind);
        json.WriteString("name", node.Name);
        if (node.Label is { } label && label != node.Name) { json.WriteString("label", label); }
        json.WriteString("status", node.Status);
        if (node.Warning is { } warning) { json.WriteString("warning", warning); }
        if (node.BlockedBy is { } blockedBy) { json.WriteString("blockedBy", blockedBy); }
        if (node.Provenance is { } provenance) { json.WriteString("provenance", provenance); }
        json.WriteNumber("rows", node.Rows);
        json.WriteNumber("durationMs", node.DurationMs);

        if (node.Error is { } error)
        {
            json.WriteStartObject("error");
            json.WriteString("code", error.Code);
            json.WriteString("message", error.Message);
            if (error.Class is { } errorClass) { json.WriteString("class", errorClass); }
            if (error.Fingerprint is { } fingerprint) { json.WriteString("fingerprint", fingerprint); }
            if (error.Diagnostic is { } diagnostic) { WriteDiagnostic(json, "diagnostic", diagnostic); }
            WriteExtra(json, error.Extra);
            json.WriteEndObject();
        }
        else
        {
            json.WriteNull("error");
        }

        if (node.Timings is { } timings)
        {
            json.WriteStartObject("timings");
            json.WriteNumber("producerStallMs", timings.ProducerStallMs);
            json.WriteNumber("consumerStallMs", timings.ConsumerStallMs);
            json.WriteEndObject();
        }

        if (node.Ops is { } ops)
        {
            json.WriteStartObject("ops");
            json.WriteNumber("executed", ops.Executed);
            json.WriteNumber("retried", ops.Retried);
            json.WriteNumber("throttle_wait_ms", ops.ThrottleWaitMs);
            json.WriteEndObject();
        }

        if (node.Partitions is { } partitions)
        {
            json.WriteStartObject("partitions");
            json.WriteNumber("total", partitions.Total);
            json.WriteNumber("completed", partitions.Completed);
            json.WriteNumber("reused", partitions.Reused);
            json.WriteNumber("resumed", partitions.Resumed);
            json.WriteEndObject();
        }

        if (node.Delivery is { } delivery)
        {
            json.WriteStartObject("delivery");
            json.WriteString("abort_semantics", delivery.AbortSemantics);
            json.WriteNumber("rows_visible", delivery.RowsVisible);
            json.WriteNumber("resumed_rows", delivery.ResumedRows);
            json.WriteEndObject();
        }

        if (node.Cdc is { } cdc)
        {
            json.WriteStartObject("cdc");
            json.WriteNumber("inserts", cdc.Inserts);
            json.WriteNumber("updates", cdc.Updates);
            json.WriteNumber("deletes", cdc.Deletes);
            if (cdc.Position is { } position) { json.WriteString("position", position); } else { json.WriteNull("position"); }
            json.WriteEndObject();
        }

        if (node.ObservedSchema is { } observed)
        {
            json.WriteStartObject("observed_schema");
            json.WriteStartArray("columns");
            foreach (var col in observed.Columns)
            {
                json.WriteStartObject();
                json.WriteString("name", col.Name);
                json.WriteString("type", col.Type);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteString("hintsHash", observed.HintsHash);
            json.WriteEndObject();
        }

        if (node.Watermark is { } wm)
        {
            json.WriteStartObject("watermark");
            json.WriteString("cursor", wm.Cursor);
            json.WriteString("type", wm.Type);
            if (wm.Withheld is { } withheld)
            {
                json.WriteNull("value");
                json.WriteString("withheld", withheld);
            }
            else
            {
                json.WriteString("value", wm.Value);
            }
            json.WriteEndObject();
        }

        if (node.CaughtUp is { } caughtUp) { json.WriteBoolean("caughtUp", caughtUp); }
        if (node.Connector is { } connector) { json.WriteString("connector", connector); }
        if (node.Connection is { } connection) { json.WriteString("connection", connection); }
        if (node.Strategy is { } strategy) { json.WriteString("strategy", strategy); }
        if (node.Stages is { } stages)
        {
            json.WriteStartObject("stages");
            Optional(json, "extractMs", stages.ExtractMs);
            Optional(json, "ingestMs", stages.IngestMs);
            Optional(json, "egressMs", stages.EgressMs);
            Optional(json, "writeMs", stages.WriteMs);
            Optional(json, "extractStartMs", stages.ExtractStartMs);
            Optional(json, "ingestStartMs", stages.IngestStartMs);
            Optional(json, "egressStartMs", stages.EgressStartMs);
            Optional(json, "writeStartMs", stages.WriteStartMs);
            json.WriteEndObject();
        }

        if (node.Attempts is { } attempts) { json.WriteNumber("attempts", attempts); }
        if (node.Remote is { } remote)
        {
            json.WriteStartObject("remote");
            Optional(json, "requests", remote.Requests);
            Optional(json, "wireBytes", remote.WireBytes);
            Optional(json, "remoteMs", remote.RemoteMs);
            Optional(json, "throttled", remote.Throttled);
            if (remote.Cost is { } cost)
            {
                json.WriteStartObject("cost");
                json.WriteNumber("units", cost.Units);
                json.WriteString("unit", cost.Unit);
                json.WriteEndObject();
            }

            if (remote.Extras is { Count: > 0 } extras)
            {
                json.WriteStartObject("extras");
                foreach (var (name, value) in extras) { json.WriteNumber(name, value); }
                json.WriteEndObject();
            }

            json.WriteEndObject();
        }

        if (node.Profile is { } profile) { NodeProfileJson.Write(json, profile); }
        if (node.Observed is { } checkObserved) { DataFactsJson.WriteObserved(json, checkObserved); }
        if (node.DataAsOf is { } dataAsOf) { DataFactsJson.WriteDataAsOf(json, dataAsOf); }
        WriteExtra(json, node.Extra);
        json.WriteEndObject();
    }

    private static void Optional(Utf8JsonWriter json, string name, long? value)
    {
        if (value is { } v) { json.WriteNumber(name, v); }
    }

    private static void WriteExtra(Utf8JsonWriter json, Dictionary<string, JsonElement>? extra)
    {
        if (extra is null) { return; }
        foreach (var (name, value) in extra)
        {
            json.WritePropertyName(name);
            value.WriteTo(json);
        }
    }
}

/// <summary>Reads <c>.pz/target/manifest.json</c> and analysis manifests.</summary>
public static class ManifestJson
{
    /// <summary>Throws <see cref="JsonException"/> on malformed input. Unknown members are ignored.</summary>
    public static Manifest Read(ReadOnlySpan<byte> utf8Json) =>
        JsonSerializer.Deserialize(utf8Json, PzContractsJsonContext.Default.Manifest)
            ?? throw new JsonException("manifest.json is empty");

    public static Manifest Read(string json) =>
        JsonSerializer.Deserialize(json, PzContractsJsonContext.Default.Manifest)
            ?? throw new JsonException("manifest.json is empty");

    /// <summary>Compact JSON in declaration order, absent members omitted; <c>Write(Read(bytes))</c> equals
    /// <c>bytes</c> for any manifest written by this method.</summary>
    public static byte[] Write(Manifest manifest) =>
        JsonSerializer.SerializeToUtf8Bytes(manifest, PzContractsJsonContext.Default.Manifest);
}
