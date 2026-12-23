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
    /// <summary>The name of the first node that failed, in completion order; absent when none failed.</summary>
    [JsonPropertyName("failedNode")] public string? FailedNode { get; init; }
    /// <summary>That node's diagnostic, with its <c>nodeId</c>; absent when no node failed.</summary>
    [JsonPropertyName("firstError")] public RunDiagnostic? FirstError { get; init; }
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
    /// <summary>The node's canonical name (<c>raw.orders</c>, <c>orders:not_null(id)</c>), absent when it equals
    /// <see cref="Name"/> or the run predates labels; show <see cref="DisplayName"/>.</summary>
    [JsonPropertyName("label")] public string? Label { get; init; }
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    /// <summary>A <c>severity: warn</c> check that found violations: what it found. The node succeeded.</summary>
    [JsonPropertyName("warning")] public string? Warning { get; init; }
    /// <summary>A sink write skipped because a blocking check failed: that check's canonical name.</summary>
    [JsonPropertyName("blockedBy")] public string? BlockedBy { get; init; }
    [JsonPropertyName("provenance")] public string? Provenance { get; init; }
    [JsonPropertyName("rows")] public long Rows { get; init; }

    /// <summary><see cref="Label"/>, else <see cref="Name"/>.</summary>
    [JsonIgnore] public string DisplayName => Label ?? Name;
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
    /// <summary>A Check node: what it measured, on pass and on fail.</summary>
    [JsonPropertyName("observed")] public CheckObserved? Observed { get; init; }
    /// <summary>A SinkWrite node with an event-time column: how fresh the data it wrote is.</summary>
    [JsonPropertyName("dataAsOf")] public DataAsOf? DataAsOf { get; init; }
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
    /// <summary>The same failure as a structured diagnostic: <see cref="Message"/> without the folded
    /// <c>pz:</c> next step, which is <see cref="RunDiagnostic.NextStep"/> here, plus the location, whether a retry
    /// can help and the docs page. Absent in files older pz wrote.</summary>
    [JsonPropertyName("diagnostic")] public RunDiagnostic? Diagnostic { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }
}

/// <summary>A run failure in the diagnostic v1 shape (the <c>diagnostic</c> schema, the same object
/// <c>pz validate --json</c> writes for an error), as run_results.json and the run events carry it. Lines and columns
/// are 1-based, columns count UTF-16 code units, a range end is exclusive, files are project-relative.</summary>
public sealed record RunDiagnostic
{
    [JsonPropertyName("code")] public string Code { get; init; } = "";
    [JsonPropertyName("message")] public string Message { get; init; } = "";
    [JsonPropertyName("file")] public string? File { get; init; }
    [JsonPropertyName("line")] public int? Line { get; init; }
    [JsonPropertyName("next_step")] public string? NextStep { get; init; }
    [JsonPropertyName("location")] public RunDiagnosticLocation? Location { get; init; }
    [JsonPropertyName("nodeId")] public string? NodeId { get; init; }
    [JsonPropertyName("fingerprint")] public string? Fingerprint { get; init; }
    [JsonPropertyName("retryable")] public bool? Retryable { get; init; }
    [JsonPropertyName("docsUrl")] public string? DocsUrl { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }

    /// <summary>The same failure as the <see cref="Pz.Contracts.Diagnostic"/> record.</summary>
    public Diagnostic ToDiagnostic() => new(Code, Message, File, Line, NextStep)
    {
        Location = Location is { } l ? new DiagnosticLocation(l.File, l.Range?.ToRange()) : null,
        NodeId = NodeId,
        Fingerprint = Fingerprint,
        Retryable = Retryable,
        DocsUrl = DocsUrl,
    };

    /// <summary>The run form of <paramref name="d"/>. Only the members a run failure carries are kept.</summary>
    public static RunDiagnostic From(Diagnostic d)
    {
        ArgumentNullException.ThrowIfNull(d);
        return new RunDiagnostic
        {
            Code = d.Code, Message = d.Message, File = d.File, Line = d.Line, NextStep = d.Hint,
            Location = d.Location is { } l ? new RunDiagnosticLocation { File = l.File, Range = RunDiagnosticRange.From(l.Range) } : null,
            NodeId = d.NodeId, Fingerprint = d.Fingerprint, Retryable = d.Retryable, DocsUrl = d.DocsUrl,
        };
    }
}

public sealed record RunDiagnosticLocation
{
    [JsonPropertyName("file")] public string File { get; init; } = "";
    [JsonPropertyName("range")] public RunDiagnosticRange? Range { get; init; }
}

public sealed record RunDiagnosticRange
{
    [JsonPropertyName("start")] public RunDiagnosticPosition Start { get; init; } = new();
    [JsonPropertyName("end")] public RunDiagnosticPosition End { get; init; } = new();

    public DiagnosticRange ToRange() => new(new(Start.Line, Start.Col), new(End.Line, End.Col));

    public static RunDiagnosticRange? From(DiagnosticRange? range) => range is { } r
        ? new RunDiagnosticRange
        {
            Start = new RunDiagnosticPosition { Line = r.Start.Line, Col = r.Start.Col },
            End = new RunDiagnosticPosition { Line = r.End.Line, Col = r.End.Col },
        }
        : null;
}

public sealed record RunDiagnosticPosition
{
    [JsonPropertyName("line")] public int Line { get; init; }
    [JsonPropertyName("col")] public int Col { get; init; }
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
/// bound), with its type name and the value rendered as text. When the cursor column is marked <c>redact</c> or
/// <c>pii</c> anywhere in the project, or hidden by any policy rule, the value is not written:
/// <see cref="Withheld"/> is <c>marked</c> and <see cref="Value"/> reads as empty.</summary>
public sealed record NodeWatermark
{
    [JsonPropertyName("cursor")] public string Cursor { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    /// <summary>Written as an explicit <c>null</c> when <see cref="Withheld"/> is set.</summary>
    [JsonPropertyName("value")] public string? Value { get; init; } = "";
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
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
