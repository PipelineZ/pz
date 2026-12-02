namespace Pz.Connectors.Abstractions;

/// <summary>Identity a connector reports about itself. <paramref name="ProtocolMajor"/> must equal
/// <see cref="ProtocolVersion.Major"/> for the host to load it.</summary>
public sealed record ConnectorInfo(string Name, string Version, int ProtocolMajor);

/// <summary>An opaque bag of configuration values (from YAML), already env-interpolated by the host.</summary>
public sealed record ConnectorConfig(IReadOnlyDictionary<string, object?> Values)
{
    public static readonly ConnectorConfig Empty = new(new Dictionary<string, object?>());
    /// <summary>The value as the author would have written it in YAML, on any machine: numbers with an
    /// invariant `.` decimal whatever the host's culture, booleans as YAML's lowercase `true`/`false`
    /// rather than .NET's <c>True</c>.</summary>
    public string? GetString(string key) => Values.TryGetValue(key, out var v)
        ? v switch
        {
            null => null,
            string s => s,
            bool b => b ? "true" : "false",
            IFormattable f => f.ToString(null, System.Globalization.CultureInfo.InvariantCulture),
            _ => v.ToString(),
        }
        : null;
    /// <summary>protobuf's <c>Struct</c> has only <c>number</c> (a double), so every integer option a
    /// process-hosted connector reads over PCP arrives as a <see cref="double"/> -- the receiving SDK
    /// normalizes an integral one to <see cref="long"/> before it reaches this dictionary, but an
    /// in-process caller can still hand a bare double straight through. <c>Convert.ToInt64</c> would
    /// silently round a fractional value (2.5 -> 2, banker's rounding) with no signal at all, so a
    /// double that is not a whole number -- or is NaN/infinite -- is refused instead of guessed.</summary>
    public long? GetInt(string key)
    {
        if (!Values.TryGetValue(key, out var v) || v is null)
        {
            return null;
        }

        if (v is double d)
        {
            // The upper bound is exclusive and spelled as 2^63: (double)long.MaxValue rounds up to it,
            // so comparing against long.MaxValue would let through the one whole number a cast wraps.
            if (!double.IsFinite(d) || d != Math.Truncate(d) || d < -9223372036854775808d || d >= 9223372036854775808d)
            {
                throw new PzConnectorException(
                    $"connector option '{key}' is {d.ToString(System.Globalization.CultureInfo.InvariantCulture)}, not a whole number",
                    isTransient: false, code: PzConnectorErrorCodes.Config);
            }

            return (long)d;
        }

        try
        {
            return Convert.ToInt64(v, System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is FormatException or InvalidCastException or OverflowException)
        {
            // The value is not echoed: an option read as a number may still hold something private.
            throw new PzConnectorException($"connector option '{key}' is not a whole number", isTransient: false,
                innerException: ex, code: PzConnectorErrorCodes.Config);
        }
    }

    /// <summary>A boolean option; <paramref name="defaultValue"/> when absent. A value that is not a boolean is
    /// refused as config (<see cref="PzConnectorErrorCodes.Config"/>), never converted by guesswork.</summary>
    public bool GetBool(string key, bool defaultValue = false)
    {
        if (!Values.TryGetValue(key, out var v) || v is null)
        {
            return defaultValue;
        }

        try
        {
            return Convert.ToBoolean(v, System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is FormatException or InvalidCastException)
        {
            throw new PzConnectorException($"connector option '{key}' is not true or false", isTransient: false,
                innerException: ex, code: PzConnectorErrorCodes.Config);
        }
    }
}

/// <summary>Names one dataset of one source plus its dataset-level options.</summary>
public sealed record DatasetSpec(string Source, string Dataset, IReadOnlyDictionary<string, object?> Options)
{
    /// <summary>When set alongside <see cref="WatermarkValue"/>, connectors MAY apply
    /// <c>cursor &gt; value</c> during extraction; ignoring it is always correct — merge dedups.
    /// A connector MUST gate the predicate on <see cref="WatermarkValue"/> being non-null too, not on
    /// this field alone: <c>SpecBuilder</c> stamps this field with the declared cursor NAME on every
    /// incremental dataset's spec — including a first run / <c>--full-refresh</c>, and the planner's
    /// planning-time probe — while <see cref="WatermarkValue"/> stays null until a watermark is
    /// actually known; a cursor-set/value-null spec is equivalent to no watermark at all.</summary>
    public string? WatermarkCursor { get; init; }

    /// <summary>The cursor value paired with <see cref="WatermarkCursor"/>, in the same canonical string
    /// form <c>Pz.Engine.State.Watermark</c> stores it in (int/bigint/decimal as plain digits, date as
    /// <c>yyyy-MM-dd</c>, timestamp as <c>yyyy-MM-ddTHH:mm:ss.ffffff</c>).</summary>
    public string? WatermarkValue { get; init; }

    /// <summary>When set (only ever alongside
    /// <see cref="WatermarkCursor"/>/<see cref="WatermarkValue"/>), a <see cref="ConnectorCapabilities.BoundedWindow"/>-
    /// declaring source MUST apply <c>cursor &lt;= value</c> during extraction (same canonical string
    /// form as <see cref="WatermarkValue"/>). Additive and execution-only, exactly like its two siblings.
    /// The engine additionally caps watermark advancement at this bound, so an over-extracting connector
    /// can never advance the cursor past the window.</summary>
    public string? WatermarkUpperBound { get; init; }

    /// <summary>When true (only ever alongside WatermarkCursor/WatermarkValue), the lower
    /// bound is inclusive — a ConnectorCapabilities.InclusiveWatermarkBound source applies
    /// <c>cursor >= value</c> instead of <c>cursor > value</c>. The engine never sets this for a connector
    /// without the capability (it pushes no bound instead — safe over-extraction; the pipeline
    /// predicate cuts), so ignoring it can never under-extract.</summary>
    public bool WatermarkLowerInclusive { get; init; }

    /// <summary>The opaque sync-state token the engine stored after the previous successful run of a
    /// `sync:` dataset (Pz.Engine SyncStateStore), replayed verbatim so the connector can resume the
    /// change feed. Null on the first run or under `--full-refresh`. The engine never inspects it.</summary>
    public string? PriorSyncState { get; init; }

    /// <summary>The sync-state token the state store held for this dataset when <c>--full-refresh</c> discarded
    /// it, so <see cref="PriorSyncState"/> is null although the dataset has run before. A change-capture source
    /// uses it to tell server-side state the store owns (the replication slot that token was read from) from
    /// state that may belong to another state store, which it must not touch. Null on a genuine first run: with
    /// no token, that state may be another store's, and dropping it would lose that store's changes. Additive;
    /// null when an older host sends no value. The engine never inspects it.</summary>
    public string? DiscardedSyncState { get; init; }

    /// <summary>True when this read must land the change-row contract
    /// (dataset declared `sync: {mode: cdc}`). The prior log position arrives via
    /// <see cref="PriorSyncState"/> (null = first run or --full-refresh = snapshot).</summary>
    public bool ChangeCapture { get; init; }

    /// <summary>Optional `sync.slot` override (Postgres slot name). Null = connector default.</summary>
    public string? ChangeCaptureSlot { get; init; }

    /// <summary>The read's <c>variant:</c> columns, which the engine turns into VARIANT after the land. A
    /// connector needs it only to produce such a column itself: a JSON file read lands each object whole as
    /// <c>record</c> when this names it. Every other connector lands JSON text as usual.</summary>
    public IReadOnlyList<string> VariantColumns { get; init; } = [];
}

/// <summary>Names one output of one sink plus write disposition and options.</summary>
public sealed record OutputSpec(string Sink, string Output, string Mode, string SchemaPolicy,
    IReadOnlyDictionary<string, object?> Options)
{
    /// <summary>Merge key columns for a <c>mode: merge</c> output, empty for every other mode.
    /// Additive -- defaults to empty so every <c>new OutputSpec(...)</c> call site keeps constructing
    /// exactly as before (mirrors <see cref="DatasetSpec.WatermarkCursor"/>'s additive-property
    /// precedent).</summary>
    public IReadOnlyList<string> Keys { get; init; } = [];

    /// <summary>`write.on_delete` ("delete"|"soft"|"ignore") for a cdc-fed
    /// merge output; null otherwise. Only sessions implementing IDeleteApplyingWriteSession ever see
    /// delete/soft (planner-guarded, PZ0339).</summary>
    public string? OnDelete { get; init; }

    /// <summary>Per-column maximum text length (Unicode code points, as DuckDB's length())
    /// observed in the staged relation, for Arrow String columns only.
    /// Null when not computed (sink lacks <see cref="ConnectorCapabilities.TextLengthStats"/>, or no
    /// string columns). A column absent from the map had no non-null value. Additive — mirrors the
    /// <see cref="Keys"/> precedent.</summary>
    public IReadOnlyDictionary<string, long>? MaxTextLengths { get; init; }

    /// <summary>Identifies this write attempt, so a sink whose destination can record a durable
    /// progress marker can recognize work a previous attempt already committed. Null when the host
    /// cannot supply one (a directly-constructed spec, or the planner's side-effect-free probe).
    /// Additive — mirrors the <see cref="Keys"/> precedent, so every existing
    /// <c>new OutputSpec(...)</c> compiles and every existing sink behaves exactly as before.
    /// See <see cref="WriteAttempt"/> for what it does and does not promise.</summary>
    public WriteAttempt? Attempt { get; init; }
}

/// <summary>Which attempt at which write this is.
///
/// <para><paramref name="Node"/> plus <paramref name="Run"/> identify the LOGICAL write;
/// <paramref name="Ordinal"/> counts attempts at it, from 1. A sink whose destination can record
/// "I already applied &lt;identity&gt;" — a transaction marker, an idempotency key, a dedupe table —
/// can use that to make a retried write effectively-once instead of at-least-once: record the identity
/// in the same transaction as the data, and on a later attempt with an ordinal that is not greater than
/// the one recorded, skip.</para>
///
/// <para>WHAT IT PROMISES: the identity is stable across every attempt the engine makes at one write
/// WITHIN one run. <paramref name="Node"/> is pz's content-addressed node id — the same output fed by
/// the same input has the same id across runs — and <paramref name="Ordinal"/> strictly increases with
/// each retry. That covers the case duplicates actually come from: a commit that reached the
/// destination and then failed to report back, which the engine can only treat as a failure and
/// retry.</para>
///
/// <para>WHAT IT DOES NOT PROMISE: nothing here spans runs. A <c>pz retry</c> re-executing a write is a
/// new run with a new <paramref name="Run"/>, so a sink cannot use this to tell that write apart from a
/// genuinely new one, and <c>append</c> stays at-least-once across runs. (The engine narrows that
/// window on its own: <c>pz retry</c> carries forward sinks it observed commit, and only re-executes
/// the ones it did not.) Do not build a cross-run dedupe on <paramref name="Run"/>.</para>
///
/// <para><c>merge</c> and <c>replace</c> are effectively-once by construction and need none of
/// this.</para></summary>
public sealed record WriteAttempt(string Node, string Run, int Ordinal);

/// <summary>Pushdown hints. Connectors ignore hints they did not declare capabilities for.
/// <paramref name="PredicateSql"/> and <paramref name="Limit"/> are optimizations: the engine
/// re-applies them locally, so honoring either is never a correctness duty. <paramref name="Columns"/>
/// is different: a source that declares <see cref="ConnectorCapabilities.ColumnPruning"/> MUST yield
/// batches carrying exactly the hinted columns, in the hint's order, on every batch — or its declared
/// schema when no hint is given — because the engine narrows the staging table on the declared
/// capability, not on what the source actually returns, and a batch shaped otherwise is refused. A
/// source that does not declare the capability ignores <paramref name="Columns"/> and yields its
/// declared schema.</summary>
public sealed record ReadHints(IReadOnlyList<string>? Columns = null, string? PredicateSql = null, long? Limit = null)
{
    public static readonly ReadHints None = new();
}

/// <summary>Batch shaping for the universal read path.</summary>
public sealed record BatchOptions(int TargetBatchBytes = 32 * 1024 * 1024, int MaxRowsPerBatch = 122_880)
{
    public static readonly BatchOptions Default = new();
}

/// <summary>A DuckDB-native scan: a SQL fragment usable as a FROM source, plus statements
/// (secrets, extension loads) the engine must execute on the DuckDB session first.</summary>
public sealed record NativeScan(string SqlFragment, IReadOnlyList<string> SetupStatements)
{
    /// <summary>Short, user-facing description of the mechanism (e.g. "read_csv") — surfaces only in
    /// planner Reason strings, never in setup statements or SQL sent to DuckDB.</summary>
    public string? Mechanism { get; init; }

    /// <summary>Additive (same discipline as <c>OutputSpec.MaxTextLengths</c>): true when the scan
    /// lets DuckDB invent the schema
    /// (contract-less csv/json <c>auto_detect</c>) rather than reading one the source itself declares
    /// (a database's catalog, parquet metadata, a <c>columns:</c> contract). The engine runs its
    /// integer-inference lint only on inferred schemas — a database DOUBLE holding big integral
    /// values was already a double at the source, so warning there would be a false positive.</summary>
    public bool SchemaInferred { get; init; }

    /// <summary>Additive: a FROM-usable fragment
    /// exposing DuckDB's own sniffer verdict for this scan's file — <c>sniff_csv('&lt;path&gt;')</c> —
    /// so the engine can ask which <c>DateFormat</c>/<c>TimestampFormat</c> the read committed to and
    /// warn when the pick was an unverifiable day/month guess. Null when there is nothing to sniff
    /// (declared contract, parquet/json, multi-file window covers); only meaningful alongside
    /// <see cref="SchemaInferred"/>. Runs on the engine's DuckDB session AFTER the scan's
    /// SetupStatements, so extensions/secrets the scan needed are already in place.</summary>
    public string? SniffFragment { get; init; }
}

/// <summary>A DuckDB-native copy: a complete COPY statement, plus setup statements to run first.</summary>
public sealed record NativeCopy(string CopySql, IReadOnlyList<string> SetupStatements)
{
    /// <summary>Short, user-facing description of the mechanism (e.g. "COPY ... (FORMAT parquet)") —
    /// surfaces only in planner Reason strings, never in setup statements or SQL sent to DuckDB.</summary>
    public string? Mechanism { get; init; }

    /// <summary>Filesystem finalizations the engine applies after the COPY succeeds. Empty for
    /// object-store copies, whose per-object PUT is already atomic.</summary>
    public IReadOnlyList<FileMove> Finalizations { get; init; } = [];

    /// <summary>The destination has no composite types (a MySQL or SQLite table, a CSV file): the engine
    /// substitutes for <c>{{source}}</c> a relation whose STRUCT, LIST, ARRAY, MAP, UNION and VARIANT columns
    /// are DuckDB <c>JSON</c>, so they land as JSON text rather than failing or as DuckDB's literal
    /// syntax. Every other column is passed through unchanged.</summary>
    public bool NestedAsJson { get; init; }
}

/// <summary>A filesystem finalization the engine applies after a successful native COPY: same-directory
/// atomic move from the temp path the COPY wrote to the final path. Object-store copies leave
/// Finalizations empty (per-object PUT is already atomic).</summary>
public sealed record FileMove(string TempPath, string FinalPath);

/// <summary>Offline config validation outcome. Empty <see cref="Errors"/> means valid.</summary>
public sealed record ValidationResult(IReadOnlyList<string> Errors)
{
    /// <summary>Non-blocking diagnostics the caller may surface (an unpinned sftp host key); they never
    /// affect <see cref="IsValid"/>. An init-only member rather than a constructor parameter: a
    /// connector compiled against the one-argument constructor must keep binding to it.</summary>
    public IReadOnlyList<string> Warnings { get; init; } = [];

    public static readonly ValidationResult Success = new([]);
    public static ValidationResult Failed(params string[] errors) => new(errors);
    public bool IsValid => Errors.Count == 0;
}

/// <summary>Online connectivity probe outcome.</summary>
public sealed record ConnectionCheck(bool Ok, string? Message = null);

/// <summary>A dataset's schema as the source will actually produce it.</summary>
public sealed record DatasetSchema(Apache.Arrow.Schema Schema);

/// <summary>What a committed write session accomplished.</summary>
public sealed record WriteResult(long RowsWritten, long BatchesWritten);
