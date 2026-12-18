using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Handlers;

/// <summary>pz_lineage -- column-level lineage of one node or column, always registered: metadata only, the
/// names of columns and nodes and how one is computed from another, never a value. <c>pz lineage --json</c>
/// prints the same envelope. Opaque entries are part of the answer, flagged with their reason, never a failure.</summary>
internal static class LineageTools
{
    internal static async Task<string> LineageAsync(
        string projectDir, PzHost pz, string node, string? column, string? direction, int? depth, CancellationToken ct)
    {
        var reference = string.IsNullOrEmpty(column) ? node : $"{node}.{column}";
        if (ParseDirection(direction, out var parsed) is { } bad)
        {
            return ToolEnvelope.Errors([bad]);
        }

        var answer = await pz.LineageAsync(projectDir, new LineageQuery(reference, parsed, depth), ct).ConfigureAwait(false);
        return Envelope(answer);
    }

    /// <summary>The envelope for a lineage answer or its failure; shared with `pz lineage --json`.</summary>
    internal static string Envelope(HostResult<LineageAnswer> answer)
    {
        if (answer.Value is not { } value || !answer.Ok)
        {
            return ToolEnvelope.Errors(answer.Errors);
        }

        return ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            LineageJson.WriteMembers(json, value.Manifest, value.Slice);
            EnvelopeJson.WriteStringArray(json, "notices", [.. answer.Notices]);
            json.WriteEndObject();
        });
    }

    /// <summary>Null input is the default direction; an unknown word is PZ0632.</summary>
    internal static PzError? ParseDirection(string? direction, out LineageDirection? parsed)
    {
        parsed = null;
        if (string.IsNullOrWhiteSpace(direction))
        {
            return null;
        }

        switch (direction.Trim().ToLowerInvariant())
        {
            case "upstream":
                parsed = LineageDirection.Upstream;
                return null;
            case "downstream":
                parsed = LineageDirection.Downstream;
                return null;
            case "both":
                parsed = LineageDirection.Both;
                return null;
            default:
                return new PzError(PzErrorCode.LineageArgumentInvalid, $"direction '{direction}' is not one of upstream, downstream, both",
                    null, null, "pass upstream, downstream or both, or leave it out");
        }
    }
}
