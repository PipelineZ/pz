using Pz.Contracts;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Artifacts;
using Pz.Engine.Preview;
using Pz.Engine.Staging;

namespace Pz.Host;

/// <summary>A fresh preview: <see cref="VarsJson"/> is the raw <c>--vars</c> object (parsed by
/// <see cref="VarOverrides.Parse"/>), <see cref="OnNotice"/> receives each engine and connector note as it
/// happens (null drops them), <see cref="OnMessage"/> the registry's advisories.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PreviewFreshRequest(
    string ProjectDir, string Node, int Limit, int Slice, string? VarsJson = null,
    Action<string>? OnNotice = null, Action<HostMessage>? OnMessage = null);

/// <summary>One thing <see cref="PzHost.Explain"/> found: the catalog entries asked for, or the error
/// naming the unknown code.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ExplainResult(IReadOnlyList<PzErrorCatalogEntry> Entries, PzError? Error);

/// <summary>The read-only operations the CLI verbs and the MCP tools share. Each returns data and
/// <see cref="HostResult{T}"/> errors; none writes to the console.</summary>
public sealed partial class PzHost
{
    /// <summary><c>pz preview --fresh</c>: computes the node in a throwaway in-memory DuckDB, never a sink or
    /// state. Every failure comes back in the result: a configuration or validation error as
    /// <see cref="HostResult{T}.Errors"/> (<see cref="HostResult{T}.IsFatal"/> as the exception says), a failed
    /// node as <see cref="HostResult{T}.NodeFailed"/>, anything else mapped by <see cref="EngineFailureMapper"/>
    /// or PZ0500 and fatal. Cancellation propagates.</summary>
    public async Task<HostResult<PreviewResult>> PreviewFreshAsync(PreviewFreshRequest request, CancellationToken ct)
    {
        try
        {
            var result = await PreviewFresh.RunAsync(
                request.ProjectDir, request.VarsJson, request.Node, request.Limit, request.Slice,
                request.OnNotice ?? (_ => { }), request.OnMessage, ct).ConfigureAwait(false);
            return new HostResult<PreviewResult>(result, [], []);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<PreviewResult>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal);
        }
        catch (PreviewNodeFailedException ex)
        {
            return new HostResult<PreviewResult>(null, [DiagnosticMapper.From(ex.Error)], [], NodeFailed: true);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new HostResult<PreviewResult>(null, [DiagnosticMapper.From(EngineFailureMapper.TryMap(ex) ?? new PzError(
                PzErrorCode.UnexpectedEngineFailure, $"pz preview failed: {ex.Message}", null, null, null))], [], true);
        }
    }

    /// <summary>A finished run's staging, sampled and redacted. A <see cref="PzValidationException"/> becomes
    /// errors; anything else propagates for the caller's own mapping.</summary>
    public async Task<HostResult<PreviewResult>> PreviewRunAsync(
        string runDir, string? runId, string node, int limit, CancellationToken ct)
    {
        try
        {
            return new HostResult<PreviewResult>(
                await PreviewRunReader.ReadAsync(runDir, runId, node, limit, ct).ConfigureAwait(false), [], []);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<PreviewResult>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal);
        }
    }

    /// <summary>One read-only SELECT over a finished run's staging. <paramref name="refuseRedactedRuns"/> is the
    /// caller's policy: a run whose project declared redacted columns is refused (PZ0612) when set. A
    /// <see cref="PzValidationException"/> becomes errors; anything else propagates.</summary>
    public async Task<HostResult<StagingQueryResult>> QueryStagingAsync(
        string runDir, string? runId, string sql, int limit, bool refuseRedactedRuns, CancellationToken ct)
    {
        try
        {
            return new HostResult<StagingQueryResult>(
                await StagingQueryRunner.RunAsync(runDir, runId, sql, limit, ct, refuseRedactedRuns)
                    .ConfigureAwait(false), [], []);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<StagingQueryResult>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal);
        }
    }

    /// <summary>The run history, newest first, at most <paramref name="limit"/> rows. The store is read lazily, so a
    /// remote one can fail part-way: nothing is returned until every row is in hand. A
    /// <see cref="PzConfigException"/> becomes the single error.</summary>
    public HostResult<IReadOnlyList<RunSummary>> ListRuns(IRunArtifactStore store, int? limit)
    {
        try
        {
            var runs = store.ReadAllNewestFirst();
            if (limit is { } n)
            {
                runs = runs.Take(n);
            }

            IReadOnlyList<RunSummary> rows = [.. runs.Select(RunSummaries.From)];
            return new HostResult<IReadOnlyList<RunSummary>>(rows, [], []);
        }
        catch (PzConfigException ex)
        {
            return new HostResult<IReadOnlyList<RunSummary>>(null, [DiagnosticMapper.From(ex.Error)], []);
        }
    }

    /// <summary>The offline error-code catalog: every entry (<paramref name="all"/>) or the one named, else the
    /// PZ0xxx error saying the code is unknown (with the nearest code as the next step).</summary>
    public static ExplainResult Explain(string? code, bool all)
    {
        if (all)
        {
            return new ExplainResult(PzErrorCatalog.All, null);
        }

        return PzErrorCatalog.Find(code!) is { } found
            ? new ExplainResult([found], null)
            : new ExplainResult([], UnknownCode(code!));
    }

    public static PzError UnknownCode(string code)
    {
        var near = PzErrorCatalog.NearestCode(code);
        return new PzError(PzErrorCode.ExplainCodeUnknown,
            $"'{code.Trim()}' is not a pz error code.", null, null,
            near is null
                ? "codes look like PZ0214; run `pz explain --all` to list them"
                : $"did you mean {near}? Run `pz explain --all` to list every code");
    }

    /// <summary>The state seams for <paramref name="project"/> with the schema ensured once (what a read that has
    /// no run of its own, such as the MCP state and history tools, needs). May throw
    /// <see cref="PzConfigException"/> for a bad <c>state:</c> config.</summary>
    public StateStores OpenReadyState(PzProject project, string projectDir)
    {
        var stores = OpenState(project, projectDir);
        stores.EnsureSchema();
        return stores;
    }
}
