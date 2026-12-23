using System.Text.Json;
using Pz.Engine.Execution;

namespace Pz.Engine.Artifacts;

/// <summary>The persisted slice identity of a prior run's SourceLoad: the JSON <c>watermark</c>
/// object's cursor/type/value. No runId — the reusing run stamps its own when re-materializing a
/// <see cref="Pz.Engine.State.Watermark"/> from this.</summary>
public sealed record PriorWatermark(string Cursor, string Type, string Value)
{
    /// <summary>True when the run withheld the value (its cursor column is marked): <see cref="Value"/> is empty and
    /// only the run's own staging (<c>pz_meta.watermark_candidates</c>) holds it.</summary>
    public bool Withheld { get; init; }
}

/// <summary>The persisted <c>error</c> object of a prior run's failed node, read back so the MCP result
/// envelope can say WHY a node failed instead of a bare "failed" status.</summary>
public sealed record PriorError(string Code, string Message, string? Class = null, string? Fingerprint = null);

/// <summary>One node from a prior run's <c>run_results.json</c>, trimmed to exactly what
/// <c>pz retry</c>'s selection needs: <see cref="Id"/> is the content-hash node id
/// (matched against the freshly recompiled dag to detect a changed node), <see cref="Name"/> is used
/// only for the human-readable "changed since the failed run" notice. <see cref="Observed"/> is
/// additive (null when the prior node carried no <c>observed_schema</c>) — round-tripped for
/// completeness/future consumers; `pz retry`'s own selection logic does not read it.
/// <see cref="Error"/> is additive (null for a non-failed node), read by the MCP execution tools'
/// result envelope. <see cref="Provenance"/> is additive (null for a normally-executed node) —
/// "reused" | "carried_forward" exactly as <c>RunResultsWriter</c> writes it, read by `pz runs`'s
/// per-run provenance summary.</summary>
public sealed record PriorNode(string Id, string Name, string Status,
    string Kind = "", long Rows = 0, PriorWatermark? Watermark = null, ObservedSchema? Observed = null,
    PriorError? Error = null, string? Provenance = null, Pz.Contracts.NodeProfile? Profile = null)
{
    /// <summary>The file's <c>label</c>: the node's canonical name, null when absent (equal to the name, or a run
    /// written before labels).</summary>
    public string? Label { get; init; }

    /// <summary>The file's <c>dataAsOf</c>: a carried-forward sink keeps what it recorded when it wrote.</summary>
    public Pz.Contracts.DataAsOf? DataAsOf { get; init; }

    /// <summary>The file's <c>observed</c>: what a check measured.</summary>
    public Pz.Contracts.CheckObserved? CheckObserved { get; init; }
}

/// <summary>The prior run <see cref="RunResultsReader.ReadLatest"/> found: <see cref="Status"/> is
/// exactly as last written by <see cref="RunResultsWriter"/>. Usually a terminal status
/// ("success" | "completed_with_failures" | "fatal"), but can also be the intermediate "running" value
/// <see cref="RunResultsWriter.WriteSnapshot"/> writes after every node completion — the value a crashed
/// run's LAST snapshot is left holding, since nothing ever wrote a terminal status over it. `pz retry`
/// treats "running" as non-retryable: the recorded nodes may all show "success"
/// even though the run never finished, so selecting on node status alone would misreport "nothing to
/// retry".
///
/// <see cref="StartedAtIso"/> and <see cref="FinishedAtIso"/> are additive (null when the
/// file carries no such key): <see cref="FinishedAtIso"/> stays null while
/// <see cref="Status"/> is "running" -- <see cref="RunResultsWriter.WriteSnapshot"/> only stamps it on
/// the terminal write, mirroring <c>SqlRunArtifactStore</c>'s <c>finished_at</c> column, which is the
/// same "null until terminal" shape. `pz runs` is their only reader.
///
/// <see cref="Command"/> is additive: the file's <c>command</c> key, null when absent, which means a run (every
/// file older pz wrote, and every run's file now). <c>"test"</c> marks a `pz test`, which `pz retry` looks
/// past. <see cref="CommandUnknown"/> is true when the store cannot tell (a SQL Server row written before the
/// store recorded the command): such a run is neither known to be a test nor known not to be.</summary>
public sealed record PriorRun(string RunId, string Status, IReadOnlyList<PriorNode> Nodes,
    string? StartedAtIso = null, string? FinishedAtIso = null, string? Command = null)
{
    /// <summary>True for a `pz test`: it changed no state, so it is never the run to retry.</summary>
    public bool IsTest => string.Equals(Command, "test", StringComparison.Ordinal);

    /// <summary>True when the store recorded no command for this run, so whether it was a `pz run` or a `pz test`
    /// is unknown. Always false for local run results (an absent key there means a run).</summary>
    public bool CommandUnknown { get; init; }

    /// <summary>The command as `pz runs` and the MCP tools show it: "test", "run", or null when unknown.</summary>
    public string? DisplayCommand => CommandUnknown ? null : Command ?? "run";
}

/// <summary>Reads the most recent parseable <c>run_results.json</c> under <c>.pz/runs/</c> for
/// <c>pz retry</c>. Run ids sort lexicographically by design (the CLI's run id
/// format is a zero-padded UTC timestamp), so "most recent" is simply "greatest by ordinal string
/// comparison" — no need to parse <c>startedAt</c>. A run dir whose file is missing, mid-write (a stray
/// <c>.tmp</c> only, no committed file — <see cref="RunResultsWriter"/>'s atomic-rename discipline means
/// this is the only way a real file could be absent), or unparseable is skipped in favor of the next
/// older one, rather than failing <c>pz retry</c> outright.</summary>
public static class RunResultsReader
{
    public static PriorRun? ReadLatest(string projectDir) => ReadAllNewestFirst(projectDir).FirstOrDefault();

    /// <summary>Every parseable run, newest first, evaluated lazily — `pz state`'s rollback menu needs
    /// the whole list while <see cref="ReadLatest"/> must still parse exactly one file.
    /// A run dir whose file is missing, mid-write, or unparseable is skipped in favor of the next older
    /// one, matching `pz retry`'s behavior.</summary>
    public static IEnumerable<PriorRun> ReadAllNewestFirst(string projectDir)
    {
        var runsDir = Path.Combine(projectDir, ".pz", "runs");
        if (!Directory.Exists(runsDir))
        {
            yield break;
        }

        var runIds = Directory.EnumerateDirectories(runsDir)
            .Select(Path.GetFileName)
            .Where(name => !string.IsNullOrEmpty(name))
            .OrderByDescending(name => name, StringComparer.Ordinal);

        foreach (var runId in runIds)
        {
            var path = Path.Combine(runsDir, runId!, "run_results.json");
            if (!File.Exists(path))
            {
                continue;
            }

            if (TryParse(runId!, path, out var parsed))
            {
                yield return parsed!;
            }
        }
    }

    private static bool TryParse(string runId, string path, out PriorRun? result)
    {
        try
        {
            using var document = JsonDocument.Parse(File.ReadAllBytes(path));
            var root = document.RootElement;
            var status = root.GetProperty("status").GetString()!;
            var startedAtIso = root.TryGetProperty("startedAt", out var startedAtEl) ? startedAtEl.GetString() : null;
            var finishedAtIso = root.TryGetProperty("finishedAt", out var finishedAtEl) ? finishedAtEl.GetString() : null;
            var command = root.TryGetProperty("command", out var commandEl) && commandEl.ValueKind == JsonValueKind.String
                ? commandEl.GetString()
                : null;

            var nodes = new List<PriorNode>();
            foreach (var node in root.GetProperty("nodes").EnumerateArray())
            {
                PriorWatermark? watermark = null;
                if (node.TryGetProperty("watermark", out var wmElement) && wmElement.ValueKind == JsonValueKind.Object)
                {
                    var cursor = wmElement.GetProperty("cursor").GetString();
                    var type = wmElement.GetProperty("type").GetString();
                    var withheld = wmElement.TryGetProperty("withheld", out var withheldEl)
                        && withheldEl.ValueKind == JsonValueKind.String;
                    var value = withheld ? "" : wmElement.TryGetProperty("value", out var valueEl) ? valueEl.GetString() : null;
                    if (cursor is not null && type is not null && value is not null)
                    {
                        watermark = new PriorWatermark(cursor, type, value) { Withheld = withheld };
                    }
                }

                var observed = node.TryGetProperty("observed_schema", out var obsElement) &&
                    obsElement.ValueKind == JsonValueKind.Object
                    ? NodeResultJson.ReadObservedSchema(obsElement)
                    : null;

                PriorError? error = null;
                if (node.TryGetProperty("error", out var errElement) && errElement.ValueKind == JsonValueKind.Object)
                {
                    var code = errElement.TryGetProperty("code", out var c) ? c.GetString() : null;
                    var message = errElement.TryGetProperty("message", out var m) ? m.GetString() : null;
                    if (code is not null && message is not null)
                    {
                        error = new PriorError(code, message,
                            errElement.TryGetProperty("class", out var cls) ? cls.GetString() : null,
                            errElement.TryGetProperty("fingerprint", out var fp) ? fp.GetString() : null);
                    }
                }

                var provenance = node.TryGetProperty("provenance", out var provEl) ? provEl.GetString() : null;
                var profile = node.TryGetProperty("profile", out var profileEl) && profileEl.ValueKind == JsonValueKind.Object
                    ? Pz.Contracts.NodeProfileJson.Read(profileEl)
                    : null;

                nodes.Add(new PriorNode(
                    node.GetProperty("id").GetString()!,
                    node.GetProperty("name").GetString()!,
                    node.GetProperty("status").GetString()!,
                    node.TryGetProperty("kind", out var kind) ? kind.GetString() ?? "" : "",
                    node.TryGetProperty("rows", out var rows) && rows.TryGetInt64(out var rowCount) ? rowCount : 0,
                    watermark, observed, error, provenance, profile)
                {
                    Label = node.TryGetProperty("label", out var label) ? label.GetString() : null,
                    DataAsOf = node.TryGetProperty("dataAsOf", out var dataAsOfEl)
                        ? Pz.Contracts.DataFactsJson.ReadDataAsOf(dataAsOfEl)
                        : null,
                    CheckObserved = node.TryGetProperty("observed", out var observedEl)
                        ? Pz.Contracts.DataFactsJson.ReadObserved(observedEl)
                        : null,
                });
            }

            result = new PriorRun(runId, status, nodes, startedAtIso, finishedAtIso, command);
            return true;
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or IOException)
        {
            // Unparseable/incomplete snapshot -- try the next older run rather than failing `pz retry`.
            result = null;
            return false;
        }
    }
}
