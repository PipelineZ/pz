using System.Buffers;
using System.Text.Json;

namespace Pz.Contracts;

/// <summary>What a run leaves behind that is worth keeping after its staged data is gone, with no cell of data in it:
/// per node the output schema, the profile the run recorded, the column lineage, and the declared description and
/// owner; plus the diagnostics of the project's analysis and, for a sandbox run, its change report. Built from the
/// run's <c>run_results.json</c>, an analysis <see cref="Manifest"/> with schemas bound and the diagnostics the
/// analysis reported. Written as <c>metadata.json</c> (schema <c>run_metadata</c>), a stability contract: members
/// are append-only and <see cref="SchemaVersion"/> changes only on a breaking change.</summary>
public sealed record RunMetadataInput(
    RunResults Run,
    Manifest Manifest,
    IReadOnlyList<Diagnostic> Diagnostics,
    ChangeReport? ChangeReport = null);

/// <summary>The one writer of <c>metadata.json</c>: compact, fixed member order, optional members omitted, LF only,
/// a final newline. Every value is a fact about the project's shape (names, types, counts, lineage); the profile's
/// min, max and frequent values are exactly what the run's profile recorded, withheld for redacted columns there.</summary>
public static class RunMetadataJson
{
    public const int SchemaVersion = 1;

    public static byte[] Write(RunMetadataInput input)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            json.WriteNumber("schemaVersion", SchemaVersion);
            json.WriteString("runId", input.Run.RunId);
            json.WriteString("project", input.Manifest.Project);
            json.WriteString("status", input.Run.Status);
            if (input.Run.StartedAt is { } startedAt) { json.WriteString("startedAt", startedAt); }
            if (input.Run.FinishedAt is { } finishedAt) { json.WriteString("finishedAt", finishedAt); }

            var results = input.Run.Nodes.ToDictionary(n => n.Id, StringComparer.Ordinal);
            json.WriteStartArray("nodes");
            foreach (var node in input.Manifest.Nodes)
            {
                results.TryGetValue(node.Id, out var result);
                json.WriteStartObject();
                json.WriteString("id", node.Id);
                json.WriteString("name", node.Name);
                json.WriteString("kind", node.Kind);
                if (result is not null) { json.WriteString("status", result.Status); }
                if (node.Description is { } description) { json.WriteString("description", description); }
                if (node.Owner is { } owner) { json.WriteString("owner", owner); }
                if (node.OutputSchema is { } schema)
                {
                    JsonSerializer.Serialize(json.WriteNamed("outputSchema"), schema, PzContractsJsonContext.Default.IReadOnlyListManifestColumn);
                }

                if (node.Lineage is { } lineage)
                {
                    JsonSerializer.Serialize(json.WriteNamed("lineage"), lineage, PzContractsJsonContext.Default.NodeLineage);
                }

                if (result?.Profile is { } profile) { NodeProfileJson.Write(json, profile); }
                json.WriteEndObject();
            }

            json.WriteEndArray();

            json.WriteStartArray("diagnostics");
            foreach (var diagnostic in input.Diagnostics) { DiagnosticsJson.WriteError(json, diagnostic); }
            json.WriteEndArray();

            if (input.ChangeReport is { } report)
            {
                json.WritePropertyName("changeReport");
                ChangeReportWriter.Write(json, report);
            }

            json.WriteEndObject();
        }

        var bytes = buffer.WrittenSpan.ToArray();
        return [.. bytes, (byte)'\n'];
    }

    /// <summary>Starts a named property and returns the writer, for writing a serialized value under it.</summary>
    private static Utf8JsonWriter WriteNamed(this Utf8JsonWriter json, string name)
    {
        json.WritePropertyName(name);
        return json;
    }
}
