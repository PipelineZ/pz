using Pz.Core.Dag;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Otel;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.Dispatch;
using Pz.Engine.State;

namespace Pz.Engine.Events;

/// <summary>Bridges the engine's <see cref="IRunEvents"/> callback seam onto a <see cref="RunEventBus"/>,
/// mapping engine types (<see cref="DagNode"/>/<see cref="NodeResult"/>) down to the primitive-only
/// <see cref="RunEvent"/> records (Pz.Diagnostics stays BCL-only) and stamping each one via
/// an injected <see cref="TimeProvider"/> (default <see cref="TimeProvider.System"/> at composition
/// sites; tests inject a fixed clock for determinism). The node-level <see cref="IRunEvents"/> members
/// (<see cref="NodeStarted"/>, <see cref="NodeProgress"/>, <see cref="RetryScheduled"/>,
/// <see cref="NodeCompleted"/>) don't carry a runId argument of their own, so this publisher stamps
/// them with the runId it was constructed for; <see cref="RunStarted"/>/<see cref="RunCompleted"/>
/// already receive their own runId argument (in practice always equal to the constructor's) and use
/// that one directly.</summary>
public sealed class RunEventPublisher(
    RunEventBus bus, string runId, TimeProvider clock, RunPhaseClock? phases = null, string? mode = null,
    long? slice = null, string? approvedPlan = null) : IRunEvents
{
    public void RunStarted(string startedRunId, string projectName, int nodeCount) =>
        bus.Publish(new RunStartedEvent(clock.GetUtcNow(), startedRunId, projectName, nodeCount)
        {
            Mode = mode,
            Slice = slice,
            ApprovedPlan = approvedPlan,
        });

    public void NodeStarted(DagNode node) =>
        bus.Publish(new NodeStartedEvent(clock.GetUtcNow(), runId, node.Id.Value, node.Kind.ToString(), node.Name)
        {
            Label = node.Label is { } label && label != node.Name ? label : null,
        });

    public void NodeProgress(DagNode node, long rowsSoFar, long bytesSoFar, long batchesSoFar) =>
        bus.Publish(new NodeProgressEvent(clock.GetUtcNow(), runId, node.Id.Value, node.Name, rowsSoFar,
            bytesSoFar, batchesSoFar));

    public void RetryScheduled(DagNode node, int attempt, int maxAttempts, TimeSpan delay, string reason) =>
        bus.Publish(new RetryScheduledEvent(clock.GetUtcNow(), runId, node.Id.Value, node.Name, attempt,
            maxAttempts, (long)delay.TotalMilliseconds, reason));

    public void BreakerStateChanged(string instance, string oldState, string newState, string trigger, TimeSpan coolDown) =>
        bus.Publish(new BreakerStateChangedEvent(clock.GetUtcNow(), runId, instance, oldState, newState, trigger,
            (long)coolDown.TotalMilliseconds));

    /// <summary>Maps the engine's <see cref="SchemaDriftDiffer.Change"/>/
    /// <see cref="SchemaColumn"/> onto the BCL-only <see cref="DriftChangePayload"/>/<see cref="SchemaColumnPayload"/>
    /// (Pz.Diagnostics stays BCL-only), same discipline as <see cref="ToOpsPayload"/>.</summary>
    public void SourceDriftDetected(DagNode node, string connection, string entity, string policy,
        IReadOnlyList<SchemaDriftDiffer.Change> changes, IReadOnlyList<SchemaColumn> observed, string hintsHash) =>
        bus.Publish(new SourceDriftDetectedEvent(clock.GetUtcNow(), runId, node.Id.Value, connection, entity,
            policy, [.. changes.Select(c => new DriftChangePayload(c.Kind, c.Column, c.From, c.To))],
            [.. observed.Select(c => new SchemaColumnPayload(c.Name, c.Type))], hintsHash));

    /// <summary>Key column names and counts only — never row values,
    /// following <see cref="SourceDriftDetected"/>'s no-connection-config discipline.</summary>
    public void MergeKeyDuplicatesDetected(DagNode node, string output, IReadOnlyList<string> keys,
        long duplicateGroups, long extraRows) =>
        bus.Publish(new MergeKeyDuplicatesDetectedEvent(clock.GetUtcNow(), runId, node.Id.Value, output,
            [.. keys], duplicateGroups, extraRows));

    /// <summary>Column names only — never row values, following
    /// <see cref="MergeKeyDuplicatesDetected"/>'s discipline.</summary>
    public void LossyIntegerInferenceDetected(DagNode node, string connection, string entity,
        IReadOnlyList<string> columns) =>
        bus.Publish(new LossyIntegerInferenceDetectedEvent(clock.GetUtcNow(), runId, node.Id.Value,
            connection, entity, [.. columns]));

    /// <summary>Column names and the picked format only — never row values, following
    /// <see cref="LossyIntegerInferenceDetected"/>'s discipline.</summary>
    public void AmbiguousDateInferenceDetected(DagNode node, string connection, string entity,
        IReadOnlyList<string> columns, string format) =>
        bus.Publish(new AmbiguousDateInferenceDetectedEvent(clock.GetUtcNow(), runId, node.Id.Value,
            connection, entity, [.. columns], format));

    public void NodeCompleted(NodeResult result) =>
        bus.Publish(new NodeCompletedEvent(clock.GetUtcNow(), runId, result.Id.Value, result.Kind.ToString(),
            result.Name, NodeResultJson.StatusName(result.Status), result.RowsMoved,
            (long)result.Duration.TotalMilliseconds, result.Error?.Code, result.Error?.Message,
            ToPayload(result.Timings), NodeResultJson.ProvenanceName(result.Provenance), ToOpsPayload(result.Ops),
            ToPartitionsPayload(result.Partitions), ToDeliveryPayload(result.Delivery),
            ToCdcPayload(result.Cdc, result.SyncStateCandidate), result.CaughtUp,
            Connector: result.Facts?.Connector, Connection: result.Facts?.Connection,
            Strategy: result.Facts?.Strategy, Stages: ToStagesPayload(result.Facts?.Stages),
            Attempts: result.Facts is { Attempts: > 0 } f ? f.Attempts : null,
            Remote: ToRemotePayload(result.Facts?.Remote),
            ErrorClass: result.ErrorClass, ErrorFingerprint: result.ErrorFingerprint,
            Diagnostic: NodeDiagnostics.ToContract(result))
        {
            Label = result.Label is { } label && label != result.Name ? label : null,
            Warning = result.Warning,
            BlockedBy = result.BlockedBy,
            Observed = result.CheckObserved,
            DataAsOf = result.DataAsOf,
        });

    /// <summary>Maps the connector's <see cref="Pz.Connectors.Abstractions.RemoteStats"/> onto the BCL-only
    /// <see cref="RemotePayload"/>; zero counts become null, and a snapshot with nothing to show maps to
    /// null so the event omits <c>remote</c> exactly as <c>run_results.json</c> does.</summary>
    private static RemotePayload? ToRemotePayload(Pz.Connectors.Abstractions.RemoteStats? remote)
    {
        if (remote is null) return null;
        var payload = new RemotePayload(
            remote.Requests > 0 ? remote.Requests : null,
            remote.WireBytes > 0 ? remote.WireBytes : null,
            remote.RemoteMs > 0 ? remote.RemoteMs : null,
            remote.Throttled > 0 ? remote.Throttled : null,
            remote.CostUnit is { } unit ? new RemoteCostPayload(remote.CostUnits ?? 0, unit) : null,
            remote.Extras.Count > 0 ? remote.Extras : null);
        return payload is { Requests: null, WireBytes: null, RemoteMs: null, Throttled: null, Cost: null, Extras: null }
            ? null
            : payload;
    }

    private static StageTimingsPayload? ToStagesPayload(StageTimings? stages) => stages is null
        ? null
        : new StageTimingsPayload(Ms(stages.Extract), Ms(stages.Ingest), Ms(stages.Egress), Ms(stages.Write),
            Ms(stages.ExtractStart), Ms(stages.IngestStart), Ms(stages.EgressStart), Ms(stages.WriteStart));

    private static long? Ms(TimeSpan? value) => value is { } v ? (long)v.TotalMilliseconds : null;

    private static NodeTimingsPayload? ToPayload(NodeTimings? timings) => timings is null
        ? null
        : new NodeTimingsPayload((long)timings.ProducerStall.TotalMilliseconds, (long)timings.ConsumerStall.TotalMilliseconds);

    /// <summary>Maps the engine's <see cref="Resilience.OpStats"/> onto the
    /// BCL-only <see cref="OpStatsPayload"/> (Pz.Diagnostics cannot reference Pz.Engine),
    /// exactly like <see cref="ToPayload"/> mirrors <see cref="NodeTimings"/>.</summary>
    private static OpStatsPayload? ToOpsPayload(Resilience.OpStats? ops) => ops is null
        ? null
        : new OpStatsPayload(ops.Executed, ops.Retried, ops.ThrottleWaitMs);

    /// <summary>Maps the engine's <see cref="PartitionStats"/> onto the BCL-only
    /// <see cref="PartitionStatsPayload"/> (Pz.Diagnostics cannot reference Pz.Engine),
    /// exactly like <see cref="ToOpsPayload"/> mirrors <see cref="Resilience.OpStats"/>.</summary>
    private static PartitionStatsPayload? ToPartitionsPayload(PartitionStats? stats) => stats is null
        ? null
        : new PartitionStatsPayload(stats.Total, stats.Completed, stats.Reused, stats.Resumed);

    /// <summary>Maps the engine's <see cref="DeliveryStats"/> onto the
    /// BCL-only <see cref="DeliveryPayload"/> — same discipline as <see cref="ToPartitionsPayload"/>.</summary>
    private static DeliveryPayload? ToDeliveryPayload(DeliveryStats? delivery) => delivery is null
        ? null
        : new DeliveryPayload(delivery.AbortSemantics, delivery.RowsVisible, delivery.ResumedRows);

    /// <summary>Maps the engine's <see cref="CdcStats"/> onto the
    /// BCL-only <see cref="CdcPayload"/> — same discipline as <see cref="ToDeliveryPayload"/>.
    /// <paramref name="syncState"/> is <see cref="NodeResult.SyncStateCandidate"/> (cdc reuses the
    /// sync-state seam for its candidate token) — its <see cref="SyncState.Token"/> becomes
    /// <c>position</c>, <c>null</c> when the connector emitted none this window.</summary>
    private static CdcPayload? ToCdcPayload(CdcStats? cdc, SyncState? syncState) => cdc is null
        ? null
        : new CdcPayload(cdc.Inserts, cdc.Updates, cdc.Deletes, syncState?.Token);

    /// <summary>The event carries the phase timings so far: <c>executeMs</c> is measured up to this event and
    /// <c>finalizeMs</c> is absent (finalize runs after it).</summary>
    public void RunCompleted(string completedRunId, RunStatus status, int succeeded, int failed, int skipped,
        TimeSpan duration) =>
        RunCompleted(completedRunId, status, succeeded, failed, skipped, duration, firstFailure: null);

    /// <summary>With a first failure the event also names it: <c>failedNode</c> and <c>firstError</c>.</summary>
    public void RunCompleted(string completedRunId, RunStatus status, int succeeded, int failed, int skipped,
        TimeSpan duration, NodeResult? firstFailure)
    {
        var statusName = RunStatusName(status);
        PzMeters.RunsCompleted.Add(1, new KeyValuePair<string, object?>("pz.run.status", statusName));
        bus.Publish(new RunCompletedEvent(clock.GetUtcNow(), completedRunId, statusName, succeeded,
            failed, skipped, (long)duration.TotalMilliseconds, phases?.Snapshot(),
            firstFailure?.Name, NodeDiagnostics.ToContract(firstFailure)));
    }

    public void ConnectorLog(string connection, string level, string message) =>
        bus.Publish(new ConnectorLogEvent(clock.GetUtcNow(), runId, level, connection, message));

    /// <summary>Caps the statement at <see cref="NodeSqlEvent.MaxChars"/>; <c>chars</c> carries the full
    /// length. The kind uses the DAG's snake_case names (<c>pipeline</c>, <c>check</c>).</summary>
    public void NodeSql(DagNode node, int attempt, string sql)
    {
        var text = NodeSqlEvent.Cap(sql, out var truncated);
        bus.Publish(new NodeSqlEvent(clock.GetUtcNow(), runId, node.Id.Value, SnakeKind(node.Kind), node.Name,
            attempt, text, truncated, sql.Length));
    }

    public void ProfileComputed(DagNode node, Pz.Contracts.NodeProfile profile) =>
        bus.Publish(new ProfileComputedEvent(clock.GetUtcNow(), runId, node.Id.Value, node.Name, profile.Mode,
            profile.Status, profile.Reason, profile.RowCount, profile.Columns.Count, profile.Sampled, profile.DurationMs));

    private static string SnakeKind(NodeKind kind) => kind switch
    {
        NodeKind.SourceLoad => "source_load",
        NodeKind.Pipeline => "pipeline",
        NodeKind.Check => "check",
        NodeKind.SinkWrite => "sink_write",
        _ => kind.ToString(),
    };

    private static string RunStatusName(RunStatus status) => status switch
    {
        RunStatus.Success => "success",
        RunStatus.CompletedWithFailures => "completed_with_failures",
        RunStatus.Fatal => "fatal",
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, "unknown run status"),
    };
}
