using System.Buffers;
using System.Text;
using System.Text.Json;

namespace Pz.Core.Validation;

/// <summary><c>docs/error-catalog.json</c>: the catalog as data, one object per code in code order, for tools that
/// build pages or links from it (the docs site's per-code pages). Byte-stable: fixed key order, two-space indent, LF,
/// final newline.</summary>
public static class ErrorCatalogJson
{
    public static string Render()
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer, new JsonWriterOptions
        {
            Indented = true,
            IndentSize = 2,
            NewLine = "\n",
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        }))
        {
            json.WriteStartObject();
            json.WriteNumber("version", 1);
            json.WriteStartArray("codes");
            foreach (var entry in PzErrorCatalog.All)
            {
                json.WriteStartObject();
                json.WriteString("code", entry.Code);
                json.WriteString("name", entry.Name);
                json.WriteString("area", entry.Area);
                json.WriteString("description", entry.Description);
                json.WriteString("fix", entry.Fix);
                json.WriteString("retryable", entry.Retryable);
                json.WriteString("docsUrl", entry.DocsUrl);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan) + "\n";
    }
}
