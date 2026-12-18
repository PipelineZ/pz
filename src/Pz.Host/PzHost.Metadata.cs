using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host;

public sealed partial class PzHost
{
    /// <summary>The <c>metadata.json</c> of a finished run: per node the output schema, profile, lineage, description
    /// and owner, plus the project's analysis diagnostics and, for a sandbox run, its change report (the
    /// <c>run_metadata</c> contract schema; no cell of data). The run is <paramref name="runId"/> or, when null, the
    /// newest under <c>.pz/runs</c>; sandbox runs are found under <c>.pz/sandbox</c>. The schemas and lineage come
    /// from an analysis (every <c>${VAR}</c> a placeholder, so no secret is needed), so the answer reflects the
    /// project as it is now: a node the run had and the project no longer has is not listed. A project that does
    /// not load, or a run that cannot be found, returns its errors.</summary>
    public async Task<HostResult<byte[]>> RunMetadataAsync(
        string projectDir, string? runId = null, CancellationToken ct = default)
    {
        var (results, runDir) = FindRun(projectDir, runId);
        if (results is null)
        {
            var named = runId is null ? "no run found under .pz/runs" : $"no run '{runId}' found under .pz/runs or .pz/sandbox";
            return new HostResult<byte[]>(null,
                [DiagnosticMapper.From(new PzError(PzErrorCode.NoPriorRun, named, null, null,
                    "run the project (or a sandbox run) first, or name an existing run id"))], []);
        }

        var analyzed = await AnalyzeAsync(projectDir,
            new AnalyzeOptions(Env: EnvPolicy.Permissive, BindSchemas: true), ct).ConfigureAwait(false);
        if (analyzed.Value is not { } manifest)
        {
            return new HostResult<byte[]>(null, analyzed.Errors, analyzed.Messages, analyzed.IsFatal);
        }

        ChangeReport? report = null;
        var reportPath = Path.Combine(runDir!, "change_report.json");
        try
        {
            report = ChangeReportReader.ReadFile(reportPath);
        }
        catch (System.Text.Json.JsonException)
        {
            // an unreadable report is left out; the rest of the metadata stands
        }

        // The analysis' errors (a pipeline whose SQL does not bind) are the diagnostics of the document, not a failure
        // of producing it: the schemas and lineage of every node that did bind are still right.
        var bytes = RunMetadataJson.Write(new RunMetadataInput(results, manifest, analyzed.Errors, report));
        return new HostResult<byte[]>(bytes, [], analyzed.Messages);
    }

    private static (RunResults? Results, string? Dir) FindRun(string projectDir, string? runId)
    {
        RunResults? best = null;
        string? bestDir = null;
        foreach (var root in new[] { "runs", "sandbox" })
        {
            var directory = Path.Combine(projectDir, ".pz", root);
            if (!Directory.Exists(directory)) { continue; }
            foreach (var file in Directory.EnumerateFiles(directory, "run_results.json", SearchOption.AllDirectories)
                .Order(StringComparer.Ordinal))
            {
                RunResults results;
                try
                {
                    results = RunResultsJson.Read(File.ReadAllText(file));
                }
                catch (Exception ex) when (ex is System.Text.Json.JsonException or IOException or UnauthorizedAccessException)
                {
                    continue;
                }

                if (runId is not null)
                {
                    if (results.RunId == runId) { return (results, Path.GetDirectoryName(file)); }
                    continue;
                }

                // The newest real run: sandbox runs are named only by id.
                if (root == "runs" && (best is null || string.CompareOrdinal(results.StartedAt, best.StartedAt) >= 0))
                {
                    best = results;
                    bestDir = Path.GetDirectoryName(file);
                }
            }
        }

        return (best, bestDir);
    }
}
