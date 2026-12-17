using Pz.Host;
using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Engine.Artifacts;

namespace Pz.Mcp.Handlers;

/// <summary>pz_runs -- the run history, always registered: metadata only (no rows, no error messages), the same
/// facts `pz runs --json` prints, read through the same <see cref="RunSummary"/> over the project's state
/// backend.</summary>
internal static class HistoryTools
{
    internal const int DefaultLimit = 20;

    internal static string Runs(string projectDir, int limit, PzHost pz)
    {
        if (limit < 1)
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.RunsLimitInvalid,
                $"pz_runs: limit must be 1 or greater (got {limit}).", null, null,
                "omit limit for the 20 most recent runs, or pass a positive number")]);
        }

        try
        {
            var project = ProjectPhases.Load(projectDir);
            var stores = pz.OpenReadyState(project, projectDir);
            // The store is read lazily, so a remote one can fail part-way through: nothing is written
            // until every row is in hand, since half a history reads as the whole of it.
            var listed = pz.ListRuns(stores.Artifacts, limit);
            if (listed.Value is not { } runs)
            {
                return ToolEnvelope.Errors(listed.Errors);
            }

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                json.WriteStartArray("runs");
                foreach (var run in runs)
                {
                    json.WriteStartObject();
                    json.WriteString("run_id", run.RunId);
                    WriteNullableString(json, "command", run.Command);
                    json.WriteString("status", run.Status);
                    WriteNullableString(json, "started_at", run.StartedAtIso);
                    WriteNullableString(json, "finished_at", run.FinishedAtIso);
                    if (run.DurationMs is { } ms)
                    {
                        json.WriteNumber("duration_ms", ms);
                    }
                    else
                    {
                        json.WriteNull("duration_ms");
                    }

                    json.WriteNumber("succeeded", run.Succeeded);
                    json.WriteNumber("failed", run.Failed);
                    json.WriteNumber("skipped", run.Skipped);
                    json.WriteNumber("reused", run.Reused);
                    json.WriteNumber("carried_forward", run.CarriedForward);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    private static void WriteNullableString(System.Text.Json.Utf8JsonWriter json, string name, string? value)
    {
        if (value is null)
        {
            json.WriteNull(name);
        }
        else
        {
            json.WriteString(name, value);
        }
    }
}
