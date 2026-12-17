using System.Text.Json;

namespace Pz.Contracts;

/// <summary>The <c>errors</c> and <c>warnings</c> JSON arrays. Each shape is part of the append-only envelope
/// contract, so there is exactly one writer per shape.</summary>
public static class DiagnosticsJson
{
    /// <summary>The <c>errors</c> array: code/message/file?/line?/next_step.</summary>
    public static void WriteErrors(Utf8JsonWriter json, IReadOnlyList<Diagnostic> errors)
    {
        json.WriteStartArray("errors");
        foreach (var e in errors)
        {
            json.WriteStartObject();
            json.WriteString("code", e.Code);
            json.WriteString("message", e.Message);
            if (e.File is { } file) { json.WriteString("file", file); }
            if (e.Line is { } line) { json.WriteNumber("line", line); }
            json.WriteString("next_step", e.Hint);
            json.WriteEndObject();
        }

        json.WriteEndArray();
    }

    /// <summary>The <c>warnings</c> array: code/message/file?/line?/hint?.</summary>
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
            json.WriteEndObject();
        }

        json.WriteEndArray();
    }
}
