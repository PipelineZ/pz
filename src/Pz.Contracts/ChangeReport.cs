using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>What a sandbox run would change, written as <c>change_report.json</c> next to the sandbox run's
/// <c>run_results.json</c>. It is information, never a verdict: a schema or effect difference does not fail a run.
/// Every array is sorted (by sink, source or node name) and every optional member is omitted when absent, so two
/// reports of the same project differ only in the values that really changed. <see cref="Slice"/> is the most rows
/// any source read landed, so every count and sample is of the slice, not of the full volume.
/// <see cref="Compare"/> is present only when the run asked to compare against the real sinks.</summary>
public sealed record ChangeReport
{
    public const int CurrentSchemaVersion = 1;

    [JsonPropertyName("schema_version")] public int SchemaVersion { get; init; } = CurrentSchemaVersion;
    [JsonPropertyName("run_id")] public string RunId { get; init; } = "";
    [JsonPropertyName("project")] public string Project { get; init; } = "";
    [JsonPropertyName("generated_at")] public string GeneratedAt { get; init; } = "";
    [JsonPropertyName("slice")] public long? Slice { get; init; }
    [JsonPropertyName("effects")] public ChangeEffects Effects { get; init; } = new();
    [JsonPropertyName("schema")] public ChangeSchema Schema { get; init; } = new();
    [JsonPropertyName("data")] public ChangeData Data { get; init; } = new();
    [JsonPropertyName("plan")] public ChangePlan Plan { get; init; } = new();
    [JsonPropertyName("compare")] public ChangeCompare? Compare { get; init; }

    /// <summary>The human reading of the report: one entry per sink output and a headline. Derived from
    /// <see cref="Schema"/>, <see cref="Effects"/> and <see cref="Compare"/>, never an input of
    /// <see cref="ChangeEffects.HashInputs"/>. Absent in a report written before it existed.</summary>
    [JsonPropertyName("summary")] public ChangeSummary? Summary { get; init; }
}

/// <summary><see cref="Headline"/> is one line over every output; <see cref="Outputs"/> has one entry per sink
/// output, ordered like <see cref="ChangeSchema.Sinks"/>.</summary>
public sealed record ChangeSummary
{
    [JsonPropertyName("headline")] public string Headline { get; init; } = "";
    [JsonPropertyName("outputs")] public IReadOnlyList<ChangeSummaryOutput> Outputs { get; init; } = [];
}

/// <summary>What the change does to one sink output. <see cref="Line"/> is a plain sentence-like rendering of the
/// structured parts: the columns it adds (name and type), the columns it removes, the columns whose type changes,
/// <see cref="Rows"/> (the sandbox's count, of the slice) and <see cref="RealRows"/> (the real target's count when
/// the run compared). <see cref="Baseline"/> says what the columns were compared with: <c>real_target</c>,
/// <c>last_run</c> or <c>none</c> (nothing to compare with, so the three column lists are empty).</summary>
public sealed record ChangeSummaryOutput
{
    [JsonPropertyName("output")] public string Output { get; init; } = "";
    [JsonPropertyName("line")] public string Line { get; init; } = "";
    [JsonPropertyName("columns_added")] public IReadOnlyList<NodeColumn> ColumnsAdded { get; init; } = [];
    [JsonPropertyName("columns_removed")] public IReadOnlyList<string> ColumnsRemoved { get; init; } = [];
    [JsonPropertyName("types_changed")] public IReadOnlyList<ChangeTypeChange> TypesChanged { get; init; } = [];
    [JsonPropertyName("rows")] public long? Rows { get; init; }
    [JsonPropertyName("real_rows")] public long? RealRows { get; init; }
    [JsonPropertyName("baseline")] public string Baseline { get; init; } = "none";
}

/// <summary>What the real run would do to the world. <see cref="HashInputs"/> is the stable core a later step hashes
/// unchanged: normalized items with content-addressed node ids and no row counts, timestamps or paths, sorted by
/// (kind, node id). Everything else here is report-only.</summary>
public sealed record ChangeEffects
{
    [JsonPropertyName("sinks")] public IReadOnlyList<ChangeSinkEffect> Sinks { get; init; } = [];
    [JsonPropertyName("sources")] public IReadOnlyList<ChangeSourceEffect> Sources { get; init; } = [];
    [JsonPropertyName("state_ops")] public IReadOnlyList<ChangeStateOp> StateOps { get; init; } = [];
    [JsonPropertyName("hash_inputs")] public IReadOnlyList<ChangeEffectItem> HashInputs { get; init; } = [];
}

/// <summary>One sink output. The flags (<see cref="ReplacesTarget"/>, <see cref="MergeKeys"/>,
/// <see cref="Duplicates"/>) say what the REAL strategy would do, computed from the output's declaration, not from
/// the sandbox's behaviour. <see cref="RealTarget"/> names the connector, connection and entity, and the declared
/// <c>path</c> when there is one; it never carries a connection value. <see cref="RowsWouldWrite"/> is exact for the
/// slice. <see cref="Status"/> is the sink node's status: <c>success</c>, <c>failed</c> or <c>skipped</c>.</summary>
public sealed record ChangeSinkEffect
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("output")] public string Output { get; init; } = "";
    [JsonPropertyName("connection")] public string Connection { get; init; } = "";
    [JsonPropertyName("connector")] public string Connector { get; init; } = "";
    [JsonPropertyName("real_target")] public string RealTarget { get; init; } = "";
    [JsonPropertyName("strategy")] public string Strategy { get; init; } = "";
    [JsonPropertyName("replaces_target")] public bool ReplacesTarget { get; init; }
    [JsonPropertyName("merge_keys")] public IReadOnlyList<string> MergeKeys { get; init; } = [];
    [JsonPropertyName("duplicates")] public string? Duplicates { get; init; }
    [JsonPropertyName("rows_would_write")] public long? RowsWouldWrite { get; init; }
    [JsonPropertyName("sliced")] public bool Sliced { get; init; }
    [JsonPropertyName("sandbox_path")] public string? SandboxPath { get; init; }
    [JsonPropertyName("status")] public string Status { get; init; } = "";
}

/// <summary><see cref="ReadShape"/> is <c>full</c>, <c>incremental</c> or <c>cdc_as_snapshot</c>.
/// <see cref="SyncState"/> is <c>untouched</c> for a dataset that has sync state.</summary>
public sealed record ChangeSourceEffect
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("connection")] public string Connection { get; init; } = "";
    [JsonPropertyName("read_shape")] public string ReadShape { get; init; } = "";
    [JsonPropertyName("rows_landed")] public long RowsLanded { get; init; }
    [JsonPropertyName("watermark")] public ChangeWatermark? Watermark { get; init; }
    [JsonPropertyName("sync_state")] public string? SyncState { get; init; }
}

/// <summary>The watermark the real run would store. <see cref="To"/> is the maximum cursor value over the slice, so
/// <see cref="Sliced"/> marks it as a lower bound of the real run's value; <see cref="From"/> is absent on a first
/// run.</summary>
public sealed record ChangeWatermark
{
    [JsonPropertyName("column")] public string Column { get; init; } = "";
    [JsonPropertyName("from")] public string? From { get; init; }
    [JsonPropertyName("to")] public string? To { get; init; }
    [JsonPropertyName("sliced")] public bool Sliced { get; init; }
    /// <summary><c>marked</c> when the cursor column is marked redact or pii, or hidden by policy: <see cref="From"/> and
    /// <see cref="To"/> are then absent.</summary>
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
}

/// <summary>A state write the real run would make and the sandbox did not: <c>watermark_advance</c>,
/// <c>sync_advance</c> or <c>baseline_record</c>.</summary>
public sealed record ChangeStateOp
{
    [JsonPropertyName("op")] public string Op { get; init; } = "";
    [JsonPropertyName("target")] public string Target { get; init; } = "";
    [JsonPropertyName("would_apply")] public bool WouldApply { get; init; }
}

/// <summary>One normalized effect. <see cref="Kind"/> is <c>sink_write</c>, <c>watermark_advance</c> or
/// <c>sync_advance</c>; <see cref="Target"/> is <c>connection/entity</c> (or <c>source.dataset</c> for state).</summary>
public sealed record ChangeEffectItem
{
    [JsonPropertyName("kind")] public string Kind { get; init; } = "";
    [JsonPropertyName("node_id")] public string NodeId { get; init; } = "";
    [JsonPropertyName("target")] public string Target { get; init; } = "";
    [JsonPropertyName("strategy")] public string? Strategy { get; init; }
    [JsonPropertyName("merge_keys")] public IReadOnlyList<string>? MergeKeys { get; init; }
    [JsonPropertyName("duplicates")] public string? Duplicates { get; init; }
}

public sealed record ChangeSchema
{
    [JsonPropertyName("sinks")] public IReadOnlyList<ChangeSinkSchema> Sinks { get; init; } = [];
}

/// <summary><see cref="Columns"/> are the observed columns of the relation the sink was fed. <see cref="Baseline"/>
/// is <c>real_target</c> when the run compared and read the real target's columns, else <c>last_run</c> when a real
/// run recorded the columns it wrote to that connection and entity (<see cref="Diff"/> is present for both), else
/// <c>none</c>. The sandbox sink is DuckDB, so a real sink's own type narrowing is not visible here.</summary>
public sealed record ChangeSinkSchema
{
    [JsonPropertyName("output")] public string Output { get; init; } = "";
    [JsonPropertyName("connection")] public string Connection { get; init; } = "";
    [JsonPropertyName("columns")] public IReadOnlyList<NodeColumn> Columns { get; init; } = [];
    [JsonPropertyName("baseline")] public string Baseline { get; init; } = "none";
    [JsonPropertyName("diff")] public ChangeSchemaDiff? Diff { get; init; }
}

public sealed record ChangeSchemaDiff
{
    [JsonPropertyName("added")] public IReadOnlyList<string> Added { get; init; } = [];
    [JsonPropertyName("removed")] public IReadOnlyList<string> Removed { get; init; } = [];
    [JsonPropertyName("type_changed")] public IReadOnlyList<ChangeTypeChange> TypeChanged { get; init; } = [];
}

public sealed record ChangeTypeChange
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("from")] public string From { get; init; } = "";
    [JsonPropertyName("to")] public string To { get; init; } = "";
}

/// <summary><see cref="Samples"/> is absent when the caller has no data access. <see cref="Notes"/> are fixed
/// sentences about how to read the numbers (slice semantics, sources sliced after the read).</summary>
public sealed record ChangeData
{
    [JsonPropertyName("checks")] public IReadOnlyList<ChangeCheck> Checks { get; init; } = [];
    [JsonPropertyName("samples")] public IReadOnlyList<ChangeSample>? Samples { get; init; }
    [JsonPropertyName("notes")] public IReadOnlyList<string> Notes { get; init; } = [];
}

/// <summary><see cref="Status"/> is <c>passed</c>, <c>failed</c> or <c>skipped</c>.</summary>
public sealed record ChangeCheck
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("message")] public string? Message { get; init; }
}

/// <summary>Up to 20 rows of one sink's input, cells as <c>pz_preview</c> writes them; a redacted column's values
/// are replaced and the column is named in <see cref="Redacted"/>.</summary>
public sealed record ChangeSample
{
    [JsonPropertyName("output")] public string Output { get; init; } = "";
    [JsonPropertyName("columns")] public IReadOnlyList<string> Columns { get; init; } = [];
    [JsonPropertyName("rows")] public IReadOnlyList<IReadOnlyList<JsonElement>> Rows { get; init; } = [];
    [JsonPropertyName("redacted")] public IReadOnlyList<string> Redacted { get; init; } = [];

    /// <summary>The cells of a <see cref="PreviewResult"/>-style sample as JSON values: numbers and booleans as
    /// themselves, null as null, every other value a string.</summary>
    public static IReadOnlyList<IReadOnlyList<JsonElement>> CellsToJson(IReadOnlyList<IReadOnlyList<PreviewCell>> rows) =>
        [.. rows.Select(row => (IReadOnlyList<JsonElement>)[.. row.Select(CellToJson)])];

    private static JsonElement CellToJson(PreviewCell cell)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            switch (cell.Kind)
            {
                case PreviewCellKind.Null: json.WriteNullValue(); break;
                case PreviewCellKind.Number: json.WriteRawValue(cell.Text!, skipInputValidation: false); break;
                case PreviewCellKind.Boolean: json.WriteBooleanValue(cell.Text == "true"); break;
                default: json.WriteStringValue(cell.Text); break;
            }
        }

        using var document = JsonDocument.Parse(buffer.WrittenMemory);
        return document.RootElement.Clone();
    }
}

public sealed record ChangePlan
{
    [JsonPropertyName("edges")] public IReadOnlyList<ChangePlanEdge> Edges { get; init; } = [];
    [JsonPropertyName("memory_budget_bytes")] public long? MemoryBudgetBytes { get; init; }
    [JsonPropertyName("warnings")] public IReadOnlyList<ChangePlanWarning> Warnings { get; init; } = [];
}

/// <summary><see cref="RealStrategy"/> is read from the real sink connector's static capabilities (<c>native_copy</c>
/// or <c>arrow</c>); the real sink is never opened. <see cref="SandboxStrategy"/> is the planned strategy of the
/// redirected write.</summary>
public sealed record ChangePlanEdge
{
    [JsonPropertyName("node")] public string Node { get; init; } = "";
    [JsonPropertyName("real_strategy")] public string RealStrategy { get; init; } = "";
    [JsonPropertyName("sandbox_strategy")] public string SandboxStrategy { get; init; } = "";
    [JsonPropertyName("reason_code")] public string? ReasonCode { get; init; }
}

public sealed record ChangePlanWarning
{
    [JsonPropertyName("code")] public string Code { get; init; } = "";
    [JsonPropertyName("node")] public string? Node { get; init; }
    [JsonPropertyName("text")] public string Text { get; init; } = "";
}

/// <summary>Row counts of the real sinks next to the sandbox's. Row-count delta only.</summary>
public sealed record ChangeCompare
{
    [JsonPropertyName("sinks")] public IReadOnlyList<ChangeCompareSink> Sinks { get; init; } = [];
}

/// <summary><see cref="Status"/> is <c>ok</c>, <c>unreadable</c> (the connector has no read side, or reading failed)
/// or <c>refused</c>. <see cref="RowCountDelta"/> is the sandbox count minus the real count, so it also reflects the
/// slice.</summary>
public sealed record ChangeCompareSink
{
    [JsonPropertyName("output")] public string Output { get; init; } = "";
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("real_rows")] public long? RealRows { get; init; }
    [JsonPropertyName("sandbox_rows")] public long SandboxRows { get; init; }
    [JsonPropertyName("row_count_delta")] public long? RowCountDelta { get; init; }
    [JsonPropertyName("note")] public string? Note { get; init; }
}
