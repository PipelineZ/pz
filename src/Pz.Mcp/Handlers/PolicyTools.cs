using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Handlers;

/// <summary>pz_policy: the rules policy.yml gives the agent that is asking, in the server's environment. Always
/// registered and read-only: it exposes nothing a flag withheld, and it exists so an agent plans inside its limits
/// instead of discovering them from a refusal. The MCP server is always the agent actor.</summary>
internal static class PolicyTools
{
    internal static string Policy(string projectDir, PzHost pz)
    {
        try
        {
            var scope = ProjectPhases.Open(pz, projectDir).Policy;
            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                json.WriteBoolean("present", scope.HasPolicy);
                json.WriteString("environment", scope.Environment);
                json.WriteString("actor", "agent");
                if (scope.Rules is { } rules)
                {
                    json.WriteString("run", rules.Run switch
                    {
                        PolicyRunScope.None => "none",
                        PolicyRunScope.Sandbox => "sandbox",
                        _ => "real",
                    });
                    json.WriteStartObject("connections");
                    WriteGlobs(json, "read", rules.ReadConnections);
                    WriteGlobs(json, "write", rules.WriteConnections);
                    json.WriteEndObject();
                    EnvelopeJson.WriteStringArray(json, "approval", rules.Approval);
                    EnvelopeJson.WriteStringArray(json, "hide_columns", rules.HideColumns);
                    json.WriteStartObject("budgets");
                    WriteNumber(json, "preview_rows", rules.Budgets.PreviewRows);
                    WriteNumber(json, "max_rows_written", rules.Budgets.MaxRowsWritten);
                    WriteNumber(json, "max_bytes_written", rules.Budgets.MaxBytesWritten);
                    json.WriteEndObject();
                }

                json.WriteString("note",
                    "policy only narrows what this server's flags allow, and a person approves a plan " +
                    "(approved_plan), never the agent that made it");
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
    }

    private static void WriteGlobs(System.Text.Json.Utf8JsonWriter json, string name, IReadOnlyList<string>? globs)
    {
        if (globs is null)
        {
            json.WriteNull(name);
        }
        else
        {
            EnvelopeJson.WriteStringArray(json, name, globs);
        }
    }

    private static void WriteNumber(System.Text.Json.Utf8JsonWriter json, string name, long? value)
    {
        if (value is { } number)
        {
            json.WriteNumber(name, number);
        }
        else
        {
            json.WriteNull(name);
        }
    }
}
