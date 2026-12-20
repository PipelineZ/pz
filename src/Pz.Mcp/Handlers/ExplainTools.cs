using Pz.Contracts;
using System.Text.Json;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Handlers;

/// <summary>pz_explain -- the offline error-code catalog, always registered: no project, no connection, no
/// files read. With a code it returns that entry; without one, every entry. `pz explain --json` prints the
/// same envelope.</summary>
internal static class ExplainTools
{
    internal static string Explain(string? code, out bool known)
    {
        known = true;
        if (string.IsNullOrWhiteSpace(code))
        {
            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                json.WriteStartArray("codes");
                foreach (var entry in PzErrorCatalog.All)
                {
                    json.WriteStartObject();
                    WriteFields(json, entry);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                json.WriteEndObject();
            });
        }

        if (PzErrorCatalog.Find(code) is { } found)
        {
            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                WriteFields(json, found);
                json.WriteEndObject();
            });
        }

        known = false;
        return ToolEnvelope.Errors([UnknownCode(code)]);
    }

    internal static PzError UnknownCode(string code)
    {
        return PzHost.UnknownCode(code);
    }

    private static void WriteFields(Utf8JsonWriter json, PzErrorCatalogEntry entry)
    {
        new ExplainEntry(entry.Code, entry.Name, entry.Area, entry.Description)
        {
            Fix = entry.Fix, Retryable = entry.Retryable, DocsUrl = entry.DocsUrl,
        }.WriteFields(json);
    }
}
