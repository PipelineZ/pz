using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>What a check node measured, on pass and on fail: the number behind the verdict, its unit, the bound it was
/// held to and whether it held. Written as <c>observed</c> on a Check node in <c>run_results.json</c> and on its
/// <c>node_completed</c> event. Absent when the check could not run (a <c>custom_sql</c> error).
///
/// A value derived from a cell (a freshness check's <see cref="Latest"/> and its <see cref="Value"/>) is withheld when
/// the column is marked <c>redact</c> or <c>pii</c> anywhere in the project or hidden by any policy rule:
/// <see cref="Withheld"/> is then <c>marked</c> and both are absent. Counts are never withheld.</summary>
public sealed record CheckObserved
{
    public const string MetricNullRows = "null_rows";
    public const string MetricDuplicateKeys = "duplicate_keys";
    public const string MetricRowCount = "row_count";
    public const string MetricAgeSeconds = "age_seconds";
    public const string MetricUnexpectedRows = "unexpected_rows";
    public const string MetricViolatingRows = "violating_rows";

    public const string UnitRows = "rows";
    public const string UnitKeys = "keys";
    public const string UnitSeconds = "seconds";

    /// <summary><c>null_rows</c>, <c>duplicate_keys</c>, <c>row_count</c>, <c>age_seconds</c>, <c>unexpected_rows</c>
    /// or <c>violating_rows</c>.</summary>
    [JsonPropertyName("metric")] public string Metric { get; init; } = "";
    /// <summary>The measured number in <see cref="Unit"/>. Absent when withheld, or for a freshness check over no
    /// non-null value.</summary>
    [JsonPropertyName("value")] public long? Value { get; init; }
    /// <summary><c>rows</c>, <c>keys</c> or <c>seconds</c>.</summary>
    [JsonPropertyName("unit")] public string Unit { get; init; } = "";
    /// <summary>The rows of the checked relation, the denominator for a rate. Absent for <c>row_count</c> (it is the
    /// value) and <c>custom_sql</c> (no relation of its own).</summary>
    [JsonPropertyName("rows")] public long? Rows { get; init; }
    [JsonPropertyName("bound")] public FactBound Bound { get; init; } = new();
    /// <summary>True when <see cref="Value"/> lies within <see cref="Bound"/>. A <c>severity: warn</c> check that did
    /// not pass still succeeds as a node.</summary>
    [JsonPropertyName("passed")] public bool Passed { get; init; }
    /// <summary>A freshness check only: the newest value of the column, ISO 8601 (<c>yyyy-MM-ddTHH:mm:ss.ffffffZ</c>,
    /// or <c>yyyy-MM-dd</c> for a DATE). Absent when withheld or when there is none.</summary>
    [JsonPropertyName("latest")] public string? Latest { get; init; }
    /// <summary><c>marked</c> when a value fact was withheld (see the type's summary); absent otherwise.</summary>
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
    /// <summary>True when the project marked or hid any column when the run compiled. A value fact is then shown to an
    /// AI reader as counts only (the reader drops it): a renamed copy of a marked column carries no mark. Absent
    /// otherwise.</summary>
    [JsonPropertyName("masked")] public bool? Masked { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }

    /// <summary>This fact with every value derived from a cell removed (a freshness check's age and newest value):
    /// what a reader that may see counts only gets.</summary>
    public CheckObserved CountsOnly() =>
        Metric == MetricAgeSeconds && (Value is not null || Latest is not null)
            ? this with { Value = null, Latest = null, Withheld = DataFactsJson.WithheldMarked }
            : this;
}

/// <summary>An inclusive bound in the metric's unit; either side may be absent (unbounded).</summary>
public sealed record FactBound
{
    [JsonPropertyName("min")] public long? Min { get; init; }
    [JsonPropertyName("max")] public long? Max { get; init; }

    /// <summary>True when <paramref name="value"/> lies within the bound.</summary>
    public bool Holds(long value) => (Min is not { } min || value >= min) && (Max is not { } max || value <= max);
}

/// <summary>How fresh the data a sink wrote is: the newest value of the sink's event-time column in what this run
/// wrote, with the row counts it was taken over. Written as <c>dataAsOf</c> on a SinkWrite node in
/// <c>run_results.json</c> and on its <c>node_completed</c> event, only when the sink has an event-time column.
///
/// For the table as a whole: a <c>replace</c> sink's data is as of <see cref="Max"/>; an <c>append</c> or
/// <c>merge</c> sink's is the greatest <see cref="Max"/> over its runs, since a run that wrote nothing new leaves the
/// table as it was. <see cref="Max"/> is withheld (<see cref="Withheld"/> <c>marked</c>) when the column is marked
/// <c>redact</c> or <c>pii</c> anywhere in the project or hidden by any policy rule.</summary>
public sealed record DataAsOf
{
    public const string SourceDeclared = "declared";
    public const string SourceFreshnessCheck = "freshness_check";
    public const string SourceUpstream = "upstream";

    /// <summary>The event-time column.</summary>
    [JsonPropertyName("column")] public string Column { get; init; } = "";
    /// <summary>How the column was chosen: <c>declared</c> (<c>event_time: true</c>), <c>freshness_check</c> (the
    /// column of a freshness check on the written pipeline) or <c>upstream</c> (the one incremental cursor or declared
    /// event time upstream).</summary>
    [JsonPropertyName("source")] public string Source { get; init; } = "";
    /// <summary>The newest event time in what was written, ISO 8601 (<c>yyyy-MM-ddTHH:mm:ss.ffffffZ</c>, a naive
    /// TIMESTAMP read as UTC, or <c>yyyy-MM-dd</c> for a DATE). Absent when withheld, when nothing was written, when
    /// every event time was null, or with a <see cref="Reason"/>.</summary>
    [JsonPropertyName("max")] public string? Max { get; init; }
    /// <summary>Rows in what the sink wrote this run.</summary>
    [JsonPropertyName("rows")] public long Rows { get; init; }
    /// <summary>Of <see cref="Rows"/>, those with no event time.</summary>
    [JsonPropertyName("nulls")] public long Nulls { get; init; }
    /// <summary>The write strategy: <c>replace</c>, <c>append</c> or <c>merge</c>.</summary>
    [JsonPropertyName("strategy")] public string Strategy { get; init; } = "";
    /// <summary><c>marked</c> when <see cref="Max"/> was withheld; absent otherwise.</summary>
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
    /// <summary>Why a declared column gave no value (it is not in what was written, or not a date or timestamp).</summary>
    [JsonPropertyName("reason")] public string? Reason { get; init; }
    /// <summary>True when the project marked or hid any column when the run compiled. A value fact is then shown to an
    /// AI reader as counts only (the reader drops it): a renamed copy of a marked column carries no mark. Absent
    /// otherwise.</summary>
    [JsonPropertyName("masked")] public bool? Masked { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }

    /// <summary>This fact without its newest value: what a reader that may see counts only gets.</summary>
    public DataAsOf CountsOnly() => Max is null ? this : this with { Max = null, Withheld = DataFactsJson.WithheldMarked };
}

/// <summary>The one writer of <see cref="CheckObserved"/> and <see cref="DataAsOf"/>, shared by <c>run_results.json</c>
/// (both writers), the NDJSON events and the SQL Server run store, so every form has the same keys in the same order.</summary>
public static class DataFactsJson
{
    public const string WithheldMarked = "marked";

    /// <summary>The newest-value format of a DATE.</summary>
    public const string DateFormat = "yyyy-MM-dd";

    /// <summary>The newest-value format of a timestamp, always UTC.</summary>
    public const string TimestampFormat = "yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'";

    public static CheckObserved? ReadObserved(JsonElement element) =>
        element.ValueKind == JsonValueKind.Object
            ? JsonSerializer.Deserialize(element, PzContractsJsonContext.Default.CheckObserved)
            : null;

    public static DataAsOf? ReadDataAsOf(JsonElement element) =>
        element.ValueKind == JsonValueKind.Object
            ? JsonSerializer.Deserialize(element, PzContractsJsonContext.Default.DataAsOf)
            : null;

    /// <summary>Writes the <c>"observed"</c> property into the already-open node object.</summary>
    public static void WriteObserved(Utf8JsonWriter json, CheckObserved observed)
    {
        ArgumentNullException.ThrowIfNull(json);
        ArgumentNullException.ThrowIfNull(observed);
        json.WriteStartObject("observed");
        json.WriteString("metric", observed.Metric);
        if (observed.Value is { } value) { json.WriteNumber("value", value); }
        json.WriteString("unit", observed.Unit);
        if (observed.Rows is { } rows) { json.WriteNumber("rows", rows); }
        json.WriteStartObject("bound");
        if (observed.Bound.Min is { } min) { json.WriteNumber("min", min); }
        if (observed.Bound.Max is { } max) { json.WriteNumber("max", max); }
        json.WriteEndObject();
        json.WriteBoolean("passed", observed.Passed);
        if (observed.Latest is { } latest) { json.WriteString("latest", latest); }
        if (observed.Withheld is { } withheld) { json.WriteString("withheld", withheld); }
        if (observed.Masked is true) { json.WriteBoolean("masked", true); }
        WriteExtra(json, observed.Extra);
        json.WriteEndObject();
    }

    /// <summary>Writes the <c>"dataAsOf"</c> property into the already-open node object.</summary>
    public static void WriteDataAsOf(Utf8JsonWriter json, DataAsOf dataAsOf)
    {
        ArgumentNullException.ThrowIfNull(json);
        ArgumentNullException.ThrowIfNull(dataAsOf);
        json.WriteStartObject("dataAsOf");
        json.WriteString("column", dataAsOf.Column);
        json.WriteString("source", dataAsOf.Source);
        if (dataAsOf.Max is { } max) { json.WriteString("max", max); }
        json.WriteNumber("rows", dataAsOf.Rows);
        json.WriteNumber("nulls", dataAsOf.Nulls);
        json.WriteString("strategy", dataAsOf.Strategy);
        if (dataAsOf.Withheld is { } withheld) { json.WriteString("withheld", withheld); }
        if (dataAsOf.Reason is { } reason) { json.WriteString("reason", reason); }
        if (dataAsOf.Masked is true) { json.WriteBoolean("masked", true); }
        WriteExtra(json, dataAsOf.Extra);
        json.WriteEndObject();
    }

    /// <summary>A timestamp as <see cref="TimestampFormat"/>, converted to UTC first.</summary>
    public static string Timestamp(DateTimeOffset value) =>
        value.UtcDateTime.ToString(TimestampFormat, CultureInfo.InvariantCulture);

    private static void WriteExtra(Utf8JsonWriter json, Dictionary<string, JsonElement>? extra)
    {
        if (extra is null) { return; }
        foreach (var (name, value) in extra)
        {
            json.WritePropertyName(name);
            value.WriteTo(json);
        }
    }
}
