using System.Text.Json;
using Pz.Core.Validation;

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
        var near = PzErrorCatalog.NearestCode(code);
        return new PzError(PzErrorCode.ExplainCodeUnknown,
            $"'{code.Trim()}' is not a pz error code.", null, null,
            near is null
                ? "codes look like PZ0214; run `pz explain --all` to list them"
                : $"did you mean {near}? Run `pz explain --all` to list every code");
    }

    private static void WriteFields(Utf8JsonWriter json, PzErrorCatalogEntry entry)
    {
        json.WriteString("code", entry.Code);
        json.WriteString("name", entry.Name);
        json.WriteString("area", entry.Area);
        json.WriteString("description", entry.Description);
    }
}
