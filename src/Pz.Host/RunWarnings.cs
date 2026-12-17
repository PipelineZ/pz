using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Rendering;

namespace Pz.Host;

/// <summary>Projects the run-time warning events onto <see cref="PzWarning"/>s -- the same facts a console prints as
/// <c>warning:</c> lines, in the same wording -- for a front end that has no console. Drift is collected under the
/// <c>warn</c> policy only: under <c>fail</c> the node itself fails with <c>PZ0331</c> and its own error already
/// tells the story. <see cref="Observe"/> runs on the renderer pump's task while <see cref="Snapshot"/> is read after
/// the drain, so the lock covers the timed-out-drain straggler case.</summary>
internal sealed class RunWarningCollector
{
    private readonly List<PzWarning> _warnings = [];
    private readonly Lock _gate = new();

    public void Observe(RunEvent evt)
    {
        var warning = evt switch
        {
            SourceDriftDetectedEvent e when e.Policy == "warn" => new PzWarning(PzErrorCode.SchemaDrift,
                $"schema drift on {e.Connection}.{e.Entity} (warn): " +
                $"{string.Join(", ", e.Changes.Select(DriftChangeFormat.Format))}",
                null, null,
                "run 'pz schema accept' to accept the new schema, or fix the source"),
            MergeKeyDuplicatesDetectedEvent e => new PzWarning(PzErrorCode.MergeKeyDuplicates,
                $"output '{e.Output}': {e.DuplicateGroups} merge key group(s) " +
                $"[{string.Join(", ", e.Keys)}] have {e.ExtraRows} duplicate staged row(s) -- merge keeps " +
                "one connector-determined survivor per key (staging order, not cursor order)",
                null, null,
                "dedup in the pipeline (e.g. max-cursor per key) if a specific row must win"),
            LossyIntegerInferenceDetectedEvent e => new PzWarning(PzErrorCode.LossyIntegerInference,
                $"{e.Connection}.{e.Entity}: column(s) [{string.Join(", ", e.Columns)}] auto-detected " +
                "as DOUBLE but hold only whole numbers beyond 2^53 -- digits may have been lost",
                null, null,
                "declare a columns: contract (e.g. bigint or hugeint) to load these losslessly"),
            AmbiguousDateInferenceDetectedEvent e => new PzWarning(PzErrorCode.AmbiguousDateInference,
                $"{e.Connection}.{e.Entity}: date column(s) [{string.Join(", ", e.Columns)}] parsed " +
                $"with assumed format {e.Format} -- every value is day/month-ambiguous, so a " +
                "month-first source is misread on every row",
                null, null,
                "normalize the source to ISO 8601, or declare the column varchar and parse it explicitly in SQL"),
            _ => null,
        };

        if (warning is null)
        {
            return;
        }

        lock (_gate)
        {
            _warnings.Add(warning);
        }
    }

    public IReadOnlyList<PzWarning> Snapshot()
    {
        lock (_gate)
        {
            return [.. _warnings];
        }
    }
}

/// <summary>Hands every event to a <see cref="RunWarningCollector"/> before the observer's renderer sees it, and
/// disposes that renderer exactly as the run would have without the tap (async first, a throwing disposal
/// propagating).</summary>
internal sealed class WarningTap(IEventRenderer inner, RunWarningCollector warnings) : IEventRenderer, IAsyncDisposable
{
    public void Render(RunEvent evt)
    {
        warnings.Observe(evt);
        inner.Render(evt);
    }

    public async ValueTask DisposeAsync()
    {
        switch (inner)
        {
            case IAsyncDisposable asyncDisposable:
                await asyncDisposable.DisposeAsync().ConfigureAwait(false);
                break;
            case IDisposable disposable:
                disposable.Dispose();
                break;
        }
    }
}
