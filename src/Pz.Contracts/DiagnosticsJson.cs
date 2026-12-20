using System.Text.Json;

namespace Pz.Contracts;

/// <summary>The <c>errors</c> and <c>warnings</c> JSON arrays. Each shape is part of the append-only envelope
/// contract, so there is exactly one writer per shape.</summary>
public static class DiagnosticsJson
{
    /// <summary>The <c>errors</c> array: code/message/file?/line?/next_step, then the optional v2 members
    /// (<c>location</c>, <c>nodeId</c>, <c>related</c>, <c>params</c>, <c>fingerprint</c>, <c>fixes</c>) that are set.</summary>
    public static void WriteErrors(Utf8JsonWriter json, IReadOnlyList<Diagnostic> errors)
    {
        json.WriteStartArray("errors");
        foreach (var e in errors)
        {
            WriteError(json, e);
        }

        json.WriteEndArray();
    }

    /// <summary>The <c>warnings</c> array: code/message/file?/line?/hint?, then the optional v2 members.</summary>
    public static void WriteWarnings(Utf8JsonWriter json, IReadOnlyList<Diagnostic> warnings)
    {
        json.WriteStartArray("warnings");
        foreach (var w in warnings)
        {
            json.WriteStartObject();
            json.WriteString("code", w.Code);
            json.WriteString("message", w.Message);
            if (w.File is { } file) { json.WriteString("file", file); }
            if (w.Line is { } line) { json.WriteNumber("line", line); }
            if (w.Hint is { } hint) { json.WriteString("hint", hint); }
            WriteOptional(json, w);
            json.WriteEndObject();
        }

        json.WriteEndArray();
    }

    /// <summary>One diagnostic as a JSON object, the same bytes as an element of <c>errors</c>.</summary>
    public static void WriteError(Utf8JsonWriter json, Diagnostic e) => WriteError(json, e, extra: null);

    /// <summary>One diagnostic as the named member <paramref name="name"/> of the open object.</summary>
    public static void WriteError(Utf8JsonWriter json, string name, Diagnostic e)
    {
        json.WritePropertyName(name);
        WriteError(json, e, extra: null);
    }

    /// <summary>The same, followed by members a newer writer added (kept by a reader), so a read-modify-write of a
    /// document holding a diagnostic loses nothing.</summary>
    internal static void WriteError(Utf8JsonWriter json, Diagnostic e, Dictionary<string, JsonElement>? extra)
    {
        json.WriteStartObject();
        json.WriteString("code", e.Code);
        json.WriteString("message", e.Message);
        if (e.File is { } file) { json.WriteString("file", file); }
        if (e.Line is { } line) { json.WriteNumber("line", line); }
        json.WriteString("next_step", e.Hint);
        WriteOptional(json, e);
        if (extra is not null)
        {
            foreach (var (key, value) in extra)
            {
                json.WritePropertyName(key);
                value.WriteTo(json);
            }
        }

        json.WriteEndObject();
    }

    private static void WriteOptional(Utf8JsonWriter json, Diagnostic d)
    {
        if (d.Location is { } location)
        {
            json.WriteStartObject("location");
            json.WriteString("file", location.File);
            WriteRange(json, location.Range);
            json.WriteEndObject();
        }

        if (d.NodeId is { } nodeId) { json.WriteString("nodeId", nodeId); }

        if (d.Related.Count > 0)
        {
            json.WriteStartArray("related");
            foreach (var related in d.Related)
            {
                json.WriteStartObject();
                json.WriteString("file", related.File);
                WriteRange(json, related.Range);
                json.WriteString("message", related.Message);
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        if (d.Params.Count > 0)
        {
            json.WriteStartObject("params");
            foreach (var key in d.Params.Keys.Order(StringComparer.Ordinal))
            {
                json.WriteString(key, d.Params[key]);
            }

            json.WriteEndObject();
        }

        if (d.Fingerprint is { } fingerprint) { json.WriteString("fingerprint", fingerprint); }

        if (d.Fixes.Count > 0)
        {
            json.WriteStartArray("fixes");
            foreach (var fix in d.Fixes)
            {
                json.WriteStartObject();
                json.WriteString("title", fix.Title);
                json.WriteStartArray("edits");
                foreach (var edit in fix.Edits)
                {
                    json.WriteStartObject();
                    json.WriteString("file", edit.File);
                    WriteRange(json, edit.Range);
                    json.WriteString("newText", edit.NewText);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        if (d.Retryable is { } retryable) { json.WriteBoolean("retryable", retryable); }
        if (d.DocsUrl is { } docsUrl) { json.WriteString("docsUrl", docsUrl); }
    }

    private static void WriteRange(Utf8JsonWriter json, DiagnosticRange? range)
    {
        if (range is not { } r)
        {
            return;
        }

        json.WriteStartObject("range");
        WritePosition(json, "start", r.Start);
        WritePosition(json, "end", r.End);
        json.WriteEndObject();
    }

    private static void WritePosition(Utf8JsonWriter json, string name, DiagnosticPosition position)
    {
        json.WriteStartObject(name);
        json.WriteNumber("line", position.Line);
        json.WriteNumber("col", position.Col);
        json.WriteEndObject();
    }
}
