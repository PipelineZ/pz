using System.Diagnostics;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Profiling;

/// <summary>What a profile run is asked to compute: the staged relation, what the node declared, the project's bounds, and
/// the columns whose cell values must never leave the run (<c>redact: true</c>).</summary>
public sealed record ProfileRequest(IDuckSession Duck, string Relation, ProfileSpec Spec, ProfileSettings Settings,
    IReadOnlyCollection<string> Redacted)
{
    /// <summary>The run's secret values: every cell value is masked against them, whole, before it is cut or used.</summary>
    public Pz.Engine.Execution.RunSecrets? Secrets { get; init; }
}

/// <summary>Computes a <see cref="NodeProfile"/> for one staged relation. The seam under <see cref="ProfileCollector"/>, so
/// the bound on a profile's running time can be tested with a runner that blocks until it is cancelled.</summary>
public interface IProfileRunner
{
    Task<NodeProfile> RunAsync(ProfileRequest request, CancellationToken ct);
}

/// <summary>Profiles a node's staged table after it landed (SourceLoad) or materialized (table-materialized Pipeline).
/// A profile never fails a node: it is bounded by <see cref="ProfileSettings.EffectiveTimeout"/> and, when it cannot be
/// computed, is recorded as skipped with a reason. Only the run's own cancellation propagates. Queries run through the
/// run's one DuckDB session against local staging, never against a source or a sink.</summary>
public sealed class ProfileCollector(IProfileRunner? runner = null, Func<TimeSpan, CancellationToken, Task>? delay = null)
{
    private readonly IProfileRunner _runner = runner ?? new DuckProfileRunner();
    private readonly Func<TimeSpan, CancellationToken, Task> _delay = delay ?? Task.Delay;

    /// <summary>The profile for <paramref name="node"/>, or null when profiling is off for it or it has no staged table.</summary>
    public async Task<NodeProfile?> CollectAsync(DagNode node, ProfileSettings settings, IDuckSession duck,
        CancellationToken ct, Pz.Engine.Execution.RunSecrets? secrets = null)
    {
        ProfileSpec? declared = null;
        IReadOnlyCollection<string> redacted = [];
        var eligible = false;
        switch (node.Definition)
        {
            case SourceDatasetDef source:
                (declared, redacted, eligible) = (source.Dataset.Profile, source.Dataset.RedactedColumns, true);
                break;
            case PipelineDef pipeline:
                (declared, redacted, eligible) = (pipeline.Profile, pipeline.RedactedColumns,
                    !string.Equals(pipeline.Materialization, "view", StringComparison.OrdinalIgnoreCase));
                break;
        }

        if (!eligible || settings.Resolve(declared) is not { } spec)
        {
            return null;
        }

        var relation = $"staging.\"{node.Name.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
        var request = new ProfileRequest(duck, relation, spec, settings, redacted) { Secrets = secrets };
        var clock = Stopwatch.StartNew();
        var profile = await RunBoundedAsync(request, settings.EffectiveTimeout, ct).ConfigureAwait(false);
        profile = profile with { DurationMs = (long)clock.Elapsed.TotalMilliseconds };
        return profile;
    }

    private async Task<NodeProfile> RunBoundedAsync(ProfileRequest request, TimeSpan timeout, CancellationToken ct)
    {
        var mode = request.Spec.Mode == ProfileMode.Full ? NodeProfile.ModeFull : NodeProfile.ModeBasic;
        using var workCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var timerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var work = Task.Run(() => _runner.RunAsync(request, workCts.Token), CancellationToken.None);
        try
        {
            if (await Task.WhenAny(work, _delay(timeout, timerCts.Token)).ConfigureAwait(false) == work)
            {
                timerCts.Cancel();
                return await work.ConfigureAwait(false);
            }

            ct.ThrowIfCancellationRequested();
            workCts.Cancel();
            await Settle(work).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            return Skipped(mode, "timeout");
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            // A profile is an observation: whatever went wrong while taking it is recorded, never raised.
            return Skipped(mode, "error");
        }
    }

    /// <summary>Waits for a cancelled runner to unwind (it holds the DuckDB connection until it does), ignoring how it ends.</summary>
    private static async Task Settle(Task work)
    {
        try { await work.ConfigureAwait(false); }
        catch (Exception) { /* the outcome of a cancelled attempt is not the failure being reported */ }
    }

    private static NodeProfile Skipped(string mode, string reason) =>
        new() { Status = NodeProfile.StatusSkipped, Reason = reason, Mode = mode };
}
