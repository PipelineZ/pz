using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host;

public sealed partial class PzHost
{
    /// <summary>The project's documentation catalog as markdown files, a pure function of the manifest and the
    /// optional <paramref name="options"/> (the intro text, the latest run). Names are in ordinal order and nothing
    /// is time-stamped, so the same inputs always give the same bytes.</summary>
    public DocsOutput RenderDocs(Manifest manifest, DocsOptions? options = null) =>
        DocsRenderer.Render(manifest, options);

    /// <summary>Analyses the project (output schemas bound and lineage built, every <c>${VAR}</c> a placeholder, so
    /// no secret is needed) and renders its catalog. <paramref name="includeRuns"/> adds the latest run's row
    /// counts. A pipeline whose SQL does not bind is a notice, not a failure, as for lineage: its columns are only
    /// those the author documented. A project that does not load or compile returns its errors.</summary>
    public async Task<HostResult<DocsOutput>> DocsAsync(
        string projectDir, bool includeRuns = false, CancellationToken ct = default)
    {
        var analyzed = await AnalyzeAsync(projectDir,
            new AnalyzeOptions(Env: EnvPolicy.Permissive, BindSchemas: true), ct).ConfigureAwait(false);
        if (analyzed.Value is not { } manifest)
        {
            return new HostResult<DocsOutput>(null, analyzed.Errors, analyzed.Messages, analyzed.IsFatal);
        }

        var messages = analyzed.Messages
            .Concat(analyzed.Errors.Select(e => new HostMessage(HostMessageKind.Notice, $"{e.Code}: {e.Message}")))
            .ToList();
        string? intro = null;
        if (manifest.Docs?.Intro is { Length: > 0 } introPath)
        {
            var full = Path.GetFullPath(Path.Combine(projectDir, introPath));
            if (File.Exists(full))
            {
                intro = await File.ReadAllTextAsync(full, ct).ConfigureAwait(false);
            }
        }

        var options = new DocsOptions(intro, includeRuns ? LatestRunResults(projectDir) : null);
        return new HostResult<DocsOutput>(RenderDocs(manifest, options), [], messages);
    }

    /// <summary>The newest finished run's results under <c>.pz/runs</c>, by start time then run id; null when none
    /// can be read.</summary>
    private static RunResults? LatestRunResults(string projectDir)
    {
        var runs = Path.Combine(projectDir, ".pz", "runs");
        if (!Directory.Exists(runs))
        {
            return null;
        }

        RunResults? latest = null;
        foreach (var file in Directory.EnumerateFiles(runs, "run_results.json", SearchOption.AllDirectories)
            .OrderBy(f => f, StringComparer.Ordinal))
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

            if (latest is null || string.CompareOrdinal(results.StartedAt, latest.StartedAt) >= 0)
            {
                latest = results;
            }
        }

        return latest;
    }

    /// <summary>The error <c>pz docs --check-coverage</c> reports (PZ0152) when documentation is under
    /// <paramref name="minPercent"/>, or null when both node and column coverage reach it.</summary>
    public Diagnostic? CheckDocsCoverage(DocsCoverage coverage, double minPercent)
    {
        if (coverage.NodePercent >= minPercent && coverage.ColumnPercent >= minPercent)
        {
            return null;
        }

        var shown = coverage.Undocumented.Take(10).ToList();
        var more = coverage.Undocumented.Count - shown.Count;
        return DiagnosticMapper.From(new PzError(PzErrorCode.DocsCoverageBelowMinimum,
            $"documentation coverage is below {minPercent:0.#}%: nodes {Percent(coverage.NodesDocumented, coverage.Nodes)}, " +
            $"columns {Percent(coverage.ColumnsDocumented, coverage.Columns)}. Undocumented: {string.Join(", ", shown)}" +
            (more > 0 ? $" and {more} more" : "") + ".",
            null, null,
            "add description: to the pipeline sidecars and entities named, or lower --min"));
    }

    private static string Percent(int part, int whole) =>
        $"{part}/{whole} ({(whole == 0 ? 100 : 100.0 * part / whole):0.#}%)";
}
