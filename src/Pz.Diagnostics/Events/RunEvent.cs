namespace Pz.Diagnostics.Events;

/// <summary>Base of the typed run-event stream. Every derived record carries
/// only primitives (strings/numbers) — never engine types like <c>NodeResult</c>/<c>DagNode</c>/<c>PzError</c>,
/// which would invert Pz.Diagnostics' BCL-only dependency direction. <see cref="At"/> is stamped by the
/// publisher via an injectable <see cref="TimeProvider"/> (default <see cref="TimeProvider.System"/>;
/// tests inject a fixed clock for determinism).</summary>
public abstract record RunEvent(DateTimeOffset At, string RunId);

/// <summary><see cref="Mode"/> and <see cref="Slice"/> are additive and absent for a real run: <c>"sandbox"</c> and the
/// per-source row cap of a sandbox run. <see cref="ApprovedPlan"/> is additive too.</summary>
public sealed record RunStartedEvent(DateTimeOffset At, string RunId, string ProjectName, int NodeCount)
    : RunEvent(At, RunId)
{
    public string? Mode { get; init; }

    public long? Slice { get; init; }

    /// <summary>The effects hash an approved plan named (<c>--approved-plan</c>) that this run matched; absent otherwise.</summary>
    public string? ApprovedPlan { get; init; }
}

/// <summary><see cref="Label"/> (additive, omitted when null): the node's canonical name when it differs from
/// <see cref="Name"/>.</summary>
public sealed record NodeStartedEvent(DateTimeOffset At, string RunId, string NodeId, string Kind, string Name)
    : RunEvent(At, RunId)
{
    public string? Label { get; init; }
}

/// <summary>Deliberately has no `rate` field: rows/sec is derivable presentation a renderer computes
/// from successive events' <see cref="RunEvent.At"/>
/// timestamps, not a value worth baking into the schema contract.</summary>
public sealed record NodeProgressEvent(DateTimeOffset At, string RunId, string NodeId, string Name,
    long Rows, long Bytes, long Batches) : RunEvent(At, RunId);

public sealed record RetryScheduledEvent(DateTimeOffset At, string RunId, string NodeId, string Name,
    int Attempt, int MaxAttempts, long DelayMs, string Reason) : RunEvent(At, RunId);

/// <summary>Fired whenever a source/sink instance's circuit breaker
/// transitions state. Unlike every other event in this stream, it is not part of any single node's
/// lifecycle — <see cref="Instance"/> is the shared instance key (<c>"conn:&lt;name&gt;"</c>, the connection
/// whether it is read or written, same granularity as <c>max_concurrency</c>) a breaker gates every node of,
/// so this can fire before, between, or independent of any one node's own start/completion. A project
/// with no <c>engine.breaker:</c> configured never publishes it at all. <see cref="CoolDownMs"/> is only
/// meaningful for a transition INTO <c>open</c> (the wait the executor gate will honor next); every other
/// transition (<c>open</c> → <c>half_open</c>, <c>half_open</c> → <c>closed</c>) carries <c>0</c>.</summary>
public sealed record BreakerStateChangedEvent(DateTimeOffset At, string RunId, string Instance, string OldState,
    string NewState, string Trigger, long CoolDownMs) : RunEvent(At, RunId);

/// <summary><see cref="Timings"/> is null for node kinds with no channel (Pipeline/Check) and for any
/// node whose execution bypassed the channel-instrumented path (the native-scan/native-copy tiers).
/// Populated for SourceLoad/SinkWrite nodes that went through their Arrow channel.
/// <see cref="Provenance"/> is additive (defaulted, so a construction that omits it still compiles):
/// null for a normally-executed node, otherwise the same wire values as <c>run_results.json</c> —
/// <c>"reused"</c> / <c>"carried_forward"</c>.
/// <see cref="Ops"/> is additive (also defaulted): the gate's operation-stats snapshot
/// for a gate-aware connector's universal-tier success, null when the connector isn't gate-aware, the
/// tier was native, or the node failed — same wire shape as <c>run_results.json</c>'s <c>ops</c>
/// object. <see cref="Partitions"/> is additive (also defaulted): partition-mode
/// extraction stats, null for non-partition-mode nodes — same wire shape as <c>run_results.json</c>'s
/// <c>partitions</c> object.
/// <see cref="Delivery"/> is additive (also defaulted): honest-abort/delivery-resume
/// stats, null unless a non-DiscardsAll sink failed or a checkpoint resume was accepted.
/// <see cref="Cdc"/> is additive (also defaulted): raw per-op change
/// counts for a cdc-shaped SourceLoad's successful collapse, null for every non-cdc dataset.
/// <see cref="CaughtUp"/> is additive (also defaulted): whether a windowed source with a stopping point
/// (<c>until</c>, or a SQL-declared ceiling) has caught up; null for every other node.
/// <see cref="Connector"/>, <see cref="Connection"/>, <see cref="Strategy"/> (<c>native_scan</c>,
/// <c>native_copy</c> or <c>arrow</c>), <see cref="Stages"/> and <see cref="Attempts"/> are additive (also
/// defaulted): the node's connector facts, null when the node never ran through the executor.
/// <see cref="ErrorClass"/> and <see cref="ErrorFingerprint"/> are additive (also defaulted): the failure class
/// and its fingerprint, present on every failed node and absent otherwise.
/// <see cref="Remote"/> is additive (also defaulted): what the connector reported about its own remote
/// system, summed across attempts and partitions; null when it reported nothing.</summary>
public sealed record NodeCompletedEvent(DateTimeOffset At, string RunId, string NodeId, string Kind,
    string Name, string Status, long Rows, long DurationMs, string? ErrorCode, string? ErrorMessage,
    NodeTimingsPayload? Timings, string? Provenance = null, OpStatsPayload? Ops = null,
    PartitionStatsPayload? Partitions = null, DeliveryPayload? Delivery = null,
    CdcPayload? Cdc = null, bool? CaughtUp = null, string? Connector = null, string? Connection = null,
    string? Strategy = null, StageTimingsPayload? Stages = null, int? Attempts = null,
    RemotePayload? Remote = null, string? ErrorClass = null, string? ErrorFingerprint = null,
    Pz.Contracts.Diagnostic? Diagnostic = null) : RunEvent(At, RunId)
{
    /// <summary>Additive, omitted when null: the node's canonical name when it differs from <see cref="Name"/>
    /// (<c>raw.orders</c> for <c>src_raw__orders</c>).</summary>
    public string? Label { get; init; }

    /// <summary>Additive, omitted when null: what a <c>severity: warn</c> check found, on a node that succeeded.</summary>
    public string? Warning { get; init; }

    /// <summary>Additive, omitted when null: the canonical name of the blocking check that held this sink write back.</summary>
    public string? BlockedBy { get; init; }

    /// <summary>Additive, omitted when null: what a Check node measured, on pass and on fail.</summary>
    public Pz.Contracts.CheckObserved? Observed { get; init; }

    /// <summary>Additive, omitted when null: how fresh the data a SinkWrite wrote is (its event-time column).</summary>
    public Pz.Contracts.DataAsOf? DataAsOf { get; init; }
}

/// <summary>A connector's remote stats for one node. Each member is null when the connector reported none
/// of it; the same shape as <c>run_results.json</c>'s <c>nodes[].remote</c>.</summary>
public sealed record RemotePayload(long? Requests, long? WireBytes, long? RemoteMs, long? Throttled,
    RemoteCostPayload? Cost, IReadOnlyList<KeyValuePair<string, double>>? Extras);

/// <summary>Provider-specific cost units and the unit's name (<c>ru</c>, <c>dbu</c>, …).</summary>
public sealed record RemoteCostPayload(double Units, string Unit);

/// <summary><see cref="Phases"/> is additive (also defaulted): per-phase milliseconds for the phases that
/// ran before this event, null when none were measured.
/// <see cref="FailedNode"/>/<see cref="FirstError"/> (additive, also defaulted): the name and diagnostic of the first
/// node that failed, in completion order; null when none failed.</summary>
public sealed record RunCompletedEvent(DateTimeOffset At, string RunId, string Status, int Succeeded,
    int Failed, int Skipped, long DurationMs, RunPhasesPayload? Phases = null, string? FailedNode = null,
    Pz.Contracts.Diagnostic? FirstError = null) : RunEvent(At, RunId);

/// <summary>One sweep of <c>.pz/runs</c> at the end of a run.
/// Published by <c>RunCommand</c> (not by <c>RunEventPublisher</c>) — retention is a CLI-side finalize
/// action, not part of any node's lifecycle and not an <c>IRunEvents</c> concern — and it is therefore
/// the LAST event of the stream, arriving after <see cref="RunCompletedEvent"/>. A project with
/// <c>retention: off</c>, and a sweep that freed nothing, publish it not at all.
///
/// Counts and byte totals only: never a run id of a SWEPT directory, never a path. <see cref="Failures"/>
/// is the number of directories the sweep could not delete; the full list stays in `pz clean`'s report,
/// because a run's event stream is not the place to enumerate them.</summary>
public sealed record RetentionSweptEvent(DateTimeOffset At, string RunId, int RunsSwept, long BytesFreed,
    int Failures) : RunEvent(At, RunId);

/// <summary>A sandbox run wrote its change report, after <c>run_completed</c>. <see cref="Path"/> is relative to the
/// project directory; <see cref="Effects"/> counts the sink writes and state changes the real run would make, and
/// <see cref="Errors"/> the nodes that failed.</summary>
public sealed record ChangeReportWrittenEvent(DateTimeOffset At, string RunId, string Path, int Effects, int Errors)
    : RunEvent(At, RunId);

/// <summary>Fired by the SourceLoad drift gate under warn AND
/// fail, before the node's completion event. Observed carries the full new schema (plus
/// HintsHash) so an event consumer can implement "accept" purely from this event. Column names/types
/// only — never connection config.</summary>
public sealed record SourceDriftDetectedEvent(DateTimeOffset At, string RunId, string NodeId,
    string Connection, string Entity, string Policy, IReadOnlyList<DriftChangePayload> Changes,
    IReadOnlyList<SchemaColumnPayload> Observed, string HintsHash) : RunEvent(At, RunId);

/// <summary>Fired by <c>SinkWriteExecutor</c> for a <c>strategy: merge</c>
/// output whose staged input holds more than one row for at least one merge-key group, before that node's
/// own completion event. The in-batch collapse keeps one connector-determined survivor per key (physical
/// staging order, NOT cursor order — the documented Absorb contract), so a stale row can win over a newer
/// one while the watermark still advances past both; this event makes that collapse loud instead of
/// silent. A warning, never a failure: event-log-shaped inputs legitimately carry duplicate keys. Key
/// column names and counts only — never row values.</summary>
public sealed record MergeKeyDuplicatesDetectedEvent(DateTimeOffset At, string RunId, string NodeId,
    string Output, IReadOnlyList<string> Keys, long DuplicateGroups, long ExtraRows) : RunEvent(At, RunId);

/// <summary>Fired by the SourceLoad integer-inference
/// lint when a schema-inferred (contract-less csv/json) read stages a DOUBLE column whose non-null
/// values are all finite integers with at least one beyond 2^53 — DuckDB auto-detect's shape for a
/// &gt;int64 integer column, so digits may already have been silently lost. A warning, never a
/// failure: genuinely floating-point data can look integral. The remedy is a <c>columns:</c> contract
/// (<c>bigint</c>/<c>ubigint</c>/<c>hugeint</c>), which loads such values losslessly and fails loudly
/// on overflow. Column names only — never row values.</summary>
public sealed record LossyIntegerInferenceDetectedEvent(DateTimeOffset At, string RunId, string NodeId,
    string Connection, string Entity, IReadOnlyList<string> Columns) : RunEvent(At, RunId);

/// <summary>Fired by the SourceLoad ambiguous-date
/// lint when a schema-inferred csv read's sniffed date/timestamp format is a day-first/month-first
/// family (e.g. <c>%d/%m/%Y</c>) and no staged value's day exceeds 12 — every value was ambiguous, so
/// the sniffer's field-order pick was a guess and a month-first source is misread on every row. A
/// warning, never a failure: the data may genuinely be day-first. The escape hatch when it is not:
/// normalize the source to ISO 8601, or declare the column <c>varchar</c> in a <c>columns:</c>
/// contract and parse it explicitly in SQL. Column names and the picked format only — never row
/// values.</summary>
public sealed record AmbiguousDateInferenceDetectedEvent(DateTimeOffset At, string RunId, string NodeId,
    string Connection, string Entity, IReadOnlyList<string> Columns, string Format) : RunEvent(At, RunId);

/// <summary>A connector's own log output. <c>Level</c> is <c>"trace"</c>/<c>"debug"</c>/<c>"info"</c>/
/// <c>"warn"</c>/<c>"error"</c>/<c>"critical"</c>, or <c>"unknown"</c> for one this build cannot name.
/// <c>Connection</c> is the connection the line is about; like <see cref="BreakerStateChangedEvent"/>
/// it belongs to no single node's lifecycle and carries no <c>NodeId</c>. <c>Message</c> holds no
/// connection config and no SQL text: a process-hosted connector's text is redacted before it gets
/// here, and an in-process connector's notice is written without any configured value in it.</summary>
public sealed record ConnectorLogEvent(DateTimeOffset At, string RunId, string Level, string Connection,
    string Message) : RunEvent(At, RunId);

/// <summary>The statement pz is about to hand DuckDB for one node, published only under <c>--log-sql</c>.
/// Pipeline nodes: the <c>CREATE OR REPLACE</c> statement after watermark substitution. <c>custom_sql</c>
/// checks: the violation count query. Never published for SourceLoad/SinkWrite nodes or built-in checks, and
/// not for a reused or carried-forward node, which executes nothing. May carry values that <c>env()</c>
/// inlined: a consumer that shows it must mask it. <see cref="Sql"/> holds at most <see cref="MaxChars"/>
/// characters; <see cref="Truncated"/> says the rest was cut and <see cref="Chars"/> is the full length.
/// <see cref="Kind"/> is <c>pipeline</c> or <c>check</c>; <see cref="Attempt"/> is 1-based, one event per
/// attempt.</summary>
public sealed record NodeSqlEvent(DateTimeOffset At, string RunId, string NodeId, string Kind, string Name,
    int Attempt, string Sql, bool Truncated, int Chars) : RunEvent(At, RunId)
{
    /// <summary>The cap on <see cref="Sql"/>, in UTF-16 characters. Keeps one NDJSON line near 130 KB after
    /// JSON escaping; the statement itself always executes in full.</summary>
    public const int MaxChars = 65_536;

    /// <summary><paramref name="sql"/> cut to <see cref="MaxChars"/> characters, never between the two halves of
    /// a surrogate pair (the cut then keeps one character fewer).</summary>
    public static string Cap(string sql, out bool truncated)
    {
        if (sql.Length <= MaxChars)
        {
            truncated = false;
            return sql;
        }

        truncated = true;
        var cut = char.IsHighSurrogate(sql[MaxChars - 1]) ? MaxChars - 1 : MaxChars;
        return sql[..cut];
    }
}

public sealed record NodeTimingsPayload(long ProducerStallMs, long ConsumerStallMs);

/// <summary>Per-stage wall time of a node's last attempt, and each stage's start in ms from the node's start
/// (its <c>node_started</c>). Every member is nullable and omitted when null. Each duration is that stage's own
/// wall time, and on the Arrow path producer and consumer overlap, so the stages do not sum to the node's
/// <c>durationMs</c>.</summary>
public sealed record StageTimingsPayload(long? ExtractMs, long? IngestMs, long? EgressMs, long? WriteMs,
    long? ExtractStartMs = null, long? IngestStartMs = null, long? EgressStartMs = null, long? WriteStartMs = null);

/// <summary>Per-phase wall time of a run. Durations only; every member is nullable and omitted when null
/// (a phase that did not run). Phases are sequential, but a phase measured up to an event may be partial.</summary>
public sealed record RunPhasesPayload(long? LoadMs, long? CompileMs, long? ValidateMs, long? RestoreCheckMs,
    long? PlanMs, long? ExecuteMs, long? FinalizeMs);

/// <summary>BCL-only twin of <c>Pz.Engine.Resilience.OpStats</c> — Pz.Diagnostics
/// cannot reference Pz.Engine, so <c>RunEventPublisher.ToOpsPayload</c> maps one onto the
/// other, exactly like <see cref="NodeTimingsPayload"/> mirrors <c>NodeTimings</c>.</summary>
public sealed record OpStatsPayload(long Executed, long Retried, long ThrottleWaitMs);

/// <summary>BCL-only twin of <c>Pz.Engine.Execution.PartitionStats</c> — same
/// mapping discipline as <see cref="OpStatsPayload"/>. Counts only; never partition ids.</summary>
public sealed record PartitionStatsPayload(long Total, long Completed, long Reused, long Resumed);

/// <summary>BCL-only twin of <c>Pz.Engine.Execution.DeliveryStats</c> —
/// same mapping discipline as <see cref="PartitionStatsPayload"/>. The abort-semantics word
/// (discards_all/best_effort/none) and counts only; never URLs, paths, keys, or tokens.</summary>
public sealed record DeliveryPayload(string AbortSemantics, long RowsVisible, long ResumedRows);

/// <summary>BCL-only twin of <c>Pz.Engine.Execution.CdcStats</c> —
/// same mapping discipline as <see cref="DeliveryPayload"/>. Raw per-op counts of the change window
/// landed before the last-event-per-key collapse — never net counts. <see cref="Position"/> is the
/// opaque candidate token (LSN / CDC log position) the cdc partition emitted for this window, or
/// <c>null</c> when the connector emitted none.</summary>
public sealed record CdcPayload(long Inserts, long Updates, long Deletes, string? Position);

/// <summary>BCL-only twin of <c>Pz.Engine.State.SchemaDriftDiffer.Change</c> — same mapping
/// discipline as <see cref="CdcPayload"/>. <see cref="Kind"/> is the wire
/// word: "added" | "removed" | "retyped".</summary>
public sealed record DriftChangePayload(string Kind, string Column, string? From, string? To);

/// <summary>BCL-only twin of <c>Pz.Engine.State.SchemaColumn</c> — same mapping discipline as
/// <see cref="DriftChangePayload"/>.</summary>
public sealed record SchemaColumnPayload(string Name, string Type);

/// <summary>A node's data profile was taken (or skipped), published right after the node's own work and before its
/// <c>node_completed</c>, only for a node that opted in (<c>profile:</c>). Counts and timing only: the profile itself,
/// with its per-column statistics, is in <c>run_results.json</c>. <see cref="Status"/> is <c>computed</c> or
/// <c>skipped</c> (then <see cref="Reason"/> says why: <c>timeout</c>, <c>row_cap</c> or <c>error</c>); a skipped profile
/// never fails the node. <see cref="Columns"/> is how many columns were profiled.</summary>
public sealed record ProfileComputedEvent(DateTimeOffset At, string RunId, string NodeId, string Name, string Mode,
    string Status, string? Reason, long? RowCount, int Columns, bool? Sampled, long DurationMs) : RunEvent(At, RunId);
