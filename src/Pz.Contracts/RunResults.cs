using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>A <c>.pz/runs/&lt;id&gt;/run_results.json</c> document. Property names are the file's own
/// (camelCase for the original keys, snake_case for the later blocks), so the document reads and writes to the
/// same bytes the engine produces. Fields are append-only: <see cref="Extra"/> keeps whatever a newer writer
/// added so a read-modify-write loses nothing.</summary>
public sealed record RunResults
{
    [JsonPropertyName("version")] public int Version { get; init; } = 1;
    [JsonPropertyName("runId")] public string RunId { get; init; } = "";
    /// <summary>The verb, present only when it is not a plain run ("test").</summary>
    [JsonPropertyName("command")] public string? Command { get; init; }
    /// <summary><c>running</c>, <c>success</c>, <c>completed_with_failures</c> or <c>fatal</c>.</summary>
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("startedAt")] public string? StartedAt { get; init; }
    /// <summary>Absent while the status is <c>running</c>.</summary>
    [JsonPropertyName("finishedAt")] public string? FinishedAt { get; init; }
    [JsonPropertyName("phases")] public RunPhases? Phases { get; init; }
    [JsonPropertyName("extensions")] public IReadOnlyList<RunExtension>? Extensions { get; init; }
    [JsonPropertyName("nodes")] public IReadOnlyList<RunNodeResult> Nodes { get; init; } = [];
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }
}

/// <summary>Per-phase wall time in milliseconds, each omitted when the phase did not run.</summary>
public sealed record RunPhases
{
    [JsonPropertyName("loadMs")] public long? LoadMs { get; init; }
    [JsonPropertyName("compileMs")] public long? CompileMs { get; init; }
    [JsonPropertyName("validateMs")] public long? ValidateMs { get; init; }
    [JsonPropertyName("restoreCheckMs")] public long? RestoreCheckMs { get; init; }
    [JsonPropertyName("planMs")] public long? PlanMs { get; init; }
    [JsonPropertyName("executeMs")] public long? ExecuteMs { get; init; }
    [JsonPropertyName("finalizeMs")] public long? FinalizeMs { get; init; }
}

public sealed record RunExtension
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("version")] public string Version { get; init; } = "";
}

/// <summary>One node's outcome. <see cref="Kind"/> is <c>SourceLoad</c>, <c>Pipeline</c>, <c>Check</c> or
/// <c>SinkWrite</c>; <see cref="Status"/> is <c>success</c>, <c>failed</c> or <c>skipped</c>;
/// <see cref="Provenance"/> is null for a node that executed, else <c>reused</c> or <c>carried_forward</c>.
/// Every block after <see cref="Error"/> is omitted from the file when the node has nothing to say there.</summary>
public sealed record RunNodeResult
{
    [JsonPropertyName("id")] public string Id { get; init; } = "";
    [JsonPropertyName("kind")] public string Kind { get; init; } = "";
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("provenance")] public string? Provenance { get; init; }
    [JsonPropertyName("rows")] public long Rows { get; init; }
    [JsonPropertyName("durationMs")] public long DurationMs { get; init; }
    /// <summary>Written as an explicit <c>null</c> for a node that did not fail.</summary>
    [JsonPropertyName("error")] public RunNodeError? Error { get; init; }
    [JsonPropertyName("timings")] public NodeTimingsBlock? Timings { get; init; }
    [JsonPropertyName("ops")] public NodeOpsBlock? Ops { get; init; }
    [JsonPropertyName("partitions")] public NodePartitionsBlock? Partitions { get; init; }
    [JsonPropertyName("delivery")] public NodeDeliveryBlock? Delivery { get; init; }
    [JsonPropertyName("cdc")] public NodeCdcBlock? Cdc { get; init; }
    [JsonPropertyName("observed_schema")] public NodeObservedSchema? ObservedSchema { get; init; }
    [JsonPropertyName("watermark")] public NodeWatermark? Watermark { get; init; }
    [JsonPropertyName("caughtUp")] public bool? CaughtUp { get; init; }
    [JsonPropertyName("connector")] public string? Connector { get; init; }
    [JsonPropertyName("connection")] public string? Connection { get; init; }
    [JsonPropertyName("strategy")] public string? Strategy { get; init; }
    [JsonPropertyName("stages")] public NodeStages? Stages { get; init; }
    [JsonPropertyName("attempts")] public int? Attempts { get; init; }
    [JsonPropertyName("remote")] public NodeRemote? Remote { get; init; }
    /// <summary>Present only for a node that opted in to profiling (<c>profile:</c>).</summary>
    [JsonPropertyName("profile")] public NodeProfile? Profile { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }
}

/// <summary>A failed node's error. <see cref="Class"/> and <see cref="Fingerprint"/> are the failure
/// classification (see the error taxonomy) and are present on every node the engine failed.</summary>
public sealed record RunNodeError
{
    [JsonPropertyName("code")] public string Code { get; init; } = "";
    [JsonPropertyName("message")] public string Message { get; init; } = "";
    [JsonPropertyName("class")] public string? Class { get; init; }
    [JsonPropertyName("fingerprint")] public string? Fingerprint { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }
}

public sealed record NodeTimingsBlock
{
    [JsonPropertyName("producerStallMs")] public long ProducerStallMs { get; init; }
    [JsonPropertyName("consumerStallMs")] public long ConsumerStallMs { get; init; }
}

public sealed record NodeOpsBlock
{
    [JsonPropertyName("executed")] public long Executed { get; init; }
    [JsonPropertyName("retried")] public long Retried { get; init; }
    [JsonPropertyName("throttle_wait_ms")] public long ThrottleWaitMs { get; init; }
}

public sealed record NodePartitionsBlock
{
    [JsonPropertyName("total")] public long Total { get; init; }
    [JsonPropertyName("completed")] public long Completed { get; init; }
    [JsonPropertyName("reused")] public long Reused { get; init; }
    [JsonPropertyName("resumed")] public long Resumed { get; init; }
}

public sealed record NodeDeliveryBlock
{
    [JsonPropertyName("abort_semantics")] public string AbortSemantics { get; init; } = "";
    [JsonPropertyName("rows_visible")] public long RowsVisible { get; init; }
    [JsonPropertyName("resumed_rows")] public long ResumedRows { get; init; }
}

/// <summary><see cref="Position"/> is written as an explicit <c>null</c> when the connector emitted no token.</summary>
public sealed record NodeCdcBlock
{
    [JsonPropertyName("inserts")] public long Inserts { get; init; }
    [JsonPropertyName("updates")] public long Updates { get; init; }
    [JsonPropertyName("deletes")] public long Deletes { get; init; }
    [JsonPropertyName("position")] public string? Position { get; init; }
}

public sealed record NodeObservedSchema
{
    [JsonPropertyName("columns")] public IReadOnlyList<NodeColumn> Columns { get; init; } = [];
    [JsonPropertyName("hintsHash")] public string HintsHash { get; init; } = "";
}

public sealed record NodeColumn
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
}

/// <summary>The slice identity a SourceLoad produced: the candidate <c>MAX(cursor)</c> (or windowed upper
/// bound), with its type name and the value rendered as text.</summary>
public sealed record NodeWatermark
{
    [JsonPropertyName("cursor")] public string Cursor { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    [JsonPropertyName("value")] public string Value { get; init; } = "";
}

/// <summary>Each stage's wall time in milliseconds, and its start offset from the node's start.</summary>
public sealed record NodeStages
{
    [JsonPropertyName("extractMs")] public long? ExtractMs { get; init; }
    [JsonPropertyName("ingestMs")] public long? IngestMs { get; init; }
    [JsonPropertyName("egressMs")] public long? EgressMs { get; init; }
    [JsonPropertyName("writeMs")] public long? WriteMs { get; init; }
    [JsonPropertyName("extractStartMs")] public long? ExtractStartMs { get; init; }
    [JsonPropertyName("ingestStartMs")] public long? IngestStartMs { get; init; }
    [JsonPropertyName("egressStartMs")] public long? EgressStartMs { get; init; }
    [JsonPropertyName("writeStartMs")] public long? WriteStartMs { get; init; }
}

/// <summary>What a connector reported about its own remote work. A count is present only when positive.</summary>
public sealed record NodeRemote
{
    [JsonPropertyName("requests")] public long? Requests { get; init; }
    [JsonPropertyName("wireBytes")] public long? WireBytes { get; init; }
    [JsonPropertyName("remoteMs")] public long? RemoteMs { get; init; }
    [JsonPropertyName("throttled")] public long? Throttled { get; init; }
    [JsonPropertyName("cost")] public NodeRemoteCost? Cost { get; init; }
    [JsonPropertyName("extras")] public Dictionary<string, double>? Extras { get; init; }
}

public sealed record NodeRemoteCost
{
    [JsonPropertyName("units")] public double Units { get; init; }
    [JsonPropertyName("unit")] public string Unit { get; init; } = "";
}
