using System.Text.Json;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>A node's data profile: counts and summary statistics of the table the run landed or materialized,
/// computed inside the run's own staging database. Present in <c>run_results.json</c> only for a node that opted in
/// (<c>profile:</c>); metadata, never rows, except <c>min</c>/<c>max</c>/<c>p50</c>/<c>topK</c>, which are cell values
/// and are withheld (<see cref="NodeProfileColumn.Withheld"/>) for any column marked <c>redact: true</c>. A profile
/// never fails a node.</summary>
public sealed record NodeProfile
{
    public const string StatusComputed = "computed";
    public const string StatusSkipped = "skipped";
    public const string ModeBasic = "basic";
    public const string ModeFull = "full";

    /// <summary><c>computed</c>, or <c>skipped</c> with a <see cref="Reason"/> (<c>timeout</c>, <c>row_cap</c>,
    /// <c>error</c>).</summary>
    [JsonPropertyName("status")] public string Status { get; init; } = StatusComputed;
    /// <summary>Why a profile is skipped, or what bounded a computed one (<c>column_cap</c>).</summary>
    [JsonPropertyName("reason")] public string? Reason { get; init; }
    /// <summary><c>basic</c> (row count and null counts) or <c>full</c> (adds min, max, distinct, mean, median, top
    /// values).</summary>
    [JsonPropertyName("mode")] public string Mode { get; init; } = ModeBasic;
    [JsonPropertyName("rowCount")] public long? RowCount { get; init; }
    /// <summary>True when the statistics were computed over a row sample; <see cref="RowCount"/> is still the whole
    /// table.</summary>
    [JsonPropertyName("sampled")] public bool? Sampled { get; init; }
    [JsonPropertyName("columns")] public IReadOnlyList<NodeProfileColumn> Columns { get; init; } = [];
    [JsonPropertyName("durationMs")] public long DurationMs { get; init; }
    /// <summary>The columns the node marked <c>redact: true</c> or <c>pii: true</c> when the run compiled, so a reader
    /// withholds what was marked then as well as what is marked now. Null in a profile written before pz 0.30.0: a
    /// reader that needs it then shows counts only.</summary>
    [JsonPropertyName("marked")] public IReadOnlyList<string>? Marked { get; init; }
    /// <summary>The part of <see cref="Marked"/> marked <c>redact: true</c>: what a human reader withholds. Null in a
    /// profile written before pz 0.30.0.</summary>
    [JsonPropertyName("markedRedacted")] public IReadOnlyList<string>? MarkedRedacted { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }

    /// <summary>This profile with every cell value removed (min, max, median, mean, frequent values): counts, null counts
    /// and distinct counts only. A column that had values is marked withheld.</summary>
    public NodeProfile WithoutCellValues() => this with
    {
        Columns = [.. Columns.Select(c => c is { Min: null, Max: null, P50: null, Mean: null, TopK: null }
            ? c
            : c with { Min = null, Max = null, P50 = null, Mean = null, TopK = null, Withheld = NodeProfileColumn.WithheldRedacted })],
    };
}

/// <summary>One column of a <see cref="NodeProfile"/>, in the table's column order. <c>Min</c>, <c>Max</c> and
/// <c>P50</c> are the values' text, typed by <see cref="Type"/>, so no precision is lost.</summary>
public sealed record NodeProfileColumn
{
    public const string WithheldRedacted = "redacted";

    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    [JsonPropertyName("nullCount")] public long NullCount { get; init; }
    [JsonPropertyName("nullPct")] public double? NullPct { get; init; }
    [JsonPropertyName("approxDistinct")] public long? ApproxDistinct { get; init; }
    [JsonPropertyName("min")] public string? Min { get; init; }
    [JsonPropertyName("max")] public string? Max { get; init; }
    [JsonPropertyName("mean")] public double? Mean { get; init; }
    [JsonPropertyName("p50")] public string? P50 { get; init; }
    [JsonPropertyName("topK")] public IReadOnlyList<NodeProfileTopValue>? TopK { get; init; }
    /// <summary>Set to <c>redacted</c> when <c>min</c>, <c>max</c>, <c>p50</c> and <c>topK</c> were left out because
    /// the column is marked <c>redact: true</c>. Counts, null counts and distinct counts are kept.</summary>
    [JsonPropertyName("withheld")] public string? Withheld { get; init; }
    [JsonExtensionData] public Dictionary<string, JsonElement>? Extra { get; init; }
}

public sealed record NodeProfileTopValue
{
    [JsonPropertyName("value")] public string Value { get; init; } = "";
    [JsonPropertyName("count")] public long Count { get; init; }
}

/// <summary>What changed between two profiles of the same node (for example two runs), as plain numbers a drift
/// check or a dashboard can threshold. A pure function of the two documents.</summary>
public sealed record ProfileDelta(double? RowCountRatio, IReadOnlyList<ColumnNullShift> NullShifts)
{
    public static ProfileDelta Compare(NodeProfile? before, NodeProfile? after)
    {
        if (before is null || after is null)
        {
            return new ProfileDelta(null, []);
        }

        double? ratio = before.RowCount is > 0 && after.RowCount is { } now ? (double)now / before.RowCount.Value : null;
        var previous = before.Columns.ToDictionary(c => c.Name, StringComparer.Ordinal);
        var shifts = new List<ColumnNullShift>();
        foreach (var column in after.Columns)
        {
            if (previous.TryGetValue(column.Name, out var old)
                && PercentNull(old, before.RowCount) is { } was && PercentNull(column, after.RowCount) is { } now2)
            {
                shifts.Add(new ColumnNullShift(column.Name, was, now2));
            }
        }

        return new ProfileDelta(ratio, shifts);
    }

    private static double? PercentNull(NodeProfileColumn column, long? rows) =>
        column.NullPct ?? (rows is > 0 ? column.NullCount * 100.0 / rows.Value : null);
}

/// <summary>A column's null percentage in two profiles; <see cref="Shift"/> is after minus before, in percentage
/// points.</summary>
public sealed record ColumnNullShift(string Column, double BeforePct, double AfterPct)
{
    public double Shift => AfterPct - BeforePct;
}

/// <summary>One earlier run's profile of the same node, reduced to what a trend needs. <see cref="NullPct"/> is set
/// only when the report is about one column.</summary>
public sealed record ProfileHistoryPoint(string RunId, string? StartedAt, string Status, long? RowCount, double? NullPct);

/// <summary>The answer to <c>pz profile</c> / <c>pz_profile</c>: one node's profile in one run (optionally narrowed to
/// one column), the same node in earlier runs, and the change against the run just before. <see cref="CountsOnly"/>
/// says every cell value (min, max, median, frequent values) was removed because the run holds redacted
/// columns.</summary>
public sealed record ProfileReport(string RunId, string Node, string? Column, bool Recomputed, bool CountsOnly,
    NodeProfile Profile, IReadOnlyList<ProfileHistoryPoint> History, ProfileDelta? Delta);

public static class ProfileReportJson
{
    /// <summary>Writes the report's fields into the already-open object, in fixed order.</summary>
    public static void WriteFields(Utf8JsonWriter json, ProfileReport report)
    {
        json.WriteString("run_id", report.RunId);
        json.WriteString("node", report.Node);
        if (report.Column is { } column) { json.WriteString("column", column); }
        json.WriteBoolean("recomputed", report.Recomputed);
        if (report.CountsOnly) { json.WriteBoolean("counts_only", true); }
        json.WritePropertyName("profile");
        NodeProfileJson.WriteValue(json, report.Profile);
        json.WriteStartArray("history");
        foreach (var point in report.History)
        {
            json.WriteStartObject();
            json.WriteString("run_id", point.RunId);
            if (point.StartedAt is { } started) { json.WriteString("started_at", started); }
            json.WriteString("status", point.Status);
            if (point.RowCount is { } rows) { json.WriteNumber("row_count", rows); }
            if (point.NullPct is { } pct) { json.WriteNumber("null_pct", pct); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        if (report.Delta is { } delta)
        {
            json.WriteStartObject("delta");
            if (delta.RowCountRatio is { } ratio) { json.WriteNumber("row_count_ratio", Math.Round(ratio, 6)); }
            json.WriteStartArray("null_shifts");
            foreach (var shift in delta.NullShifts)
            {
                json.WriteStartObject();
                json.WriteString("column", shift.Column);
                json.WriteNumber("before_pct", shift.BeforePct);
                json.WriteNumber("after_pct", shift.AfterPct);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteEndObject();
        }
    }
}

/// <summary>The one writer of a profile's bytes, used by <c>run_results.json</c> and anything that carries a profile on
/// its own. Fixed key order, optional keys omitted.</summary>
public static class NodeProfileJson
{
    /// <summary>Reads a profile object (as <c>run_results.json</c> carries it); unknown members are skipped.</summary>
    public static NodeProfile? Read(JsonElement element) =>
        JsonSerializer.Deserialize(element, PzContractsJsonContext.Default.NodeProfile);

    /// <summary>Writes the <c>"profile"</c> property into the already-open node object.</summary>
    public static void Write(Utf8JsonWriter json, NodeProfile profile)
    {
        json.WritePropertyName("profile");
        WriteValue(json, profile);
    }

    public static void WriteValue(Utf8JsonWriter json, NodeProfile profile)
    {
        json.WriteStartObject();
        json.WriteString("status", profile.Status);
        if (profile.Reason is { } reason) { json.WriteString("reason", reason); }
        json.WriteString("mode", profile.Mode);
        if (profile.RowCount is { } rows) { json.WriteNumber("rowCount", rows); }
        if (profile.Sampled is { } sampled) { json.WriteBoolean("sampled", sampled); }
        json.WriteStartArray("columns");
        foreach (var c in profile.Columns)
        {
            json.WriteStartObject();
            json.WriteString("name", c.Name);
            json.WriteString("type", c.Type);
            json.WriteNumber("nullCount", c.NullCount);
            if (c.NullPct is { } pct) { json.WriteNumber("nullPct", pct); }
            if (c.ApproxDistinct is { } distinct) { json.WriteNumber("approxDistinct", distinct); }
            if (c.Min is { } min) { json.WriteString("min", min); }
            if (c.Max is { } max) { json.WriteString("max", max); }
            if (c.Mean is { } mean) { json.WriteNumber("mean", mean); }
            if (c.P50 is { } p50) { json.WriteString("p50", p50); }
            if (c.TopK is { } top)
            {
                json.WriteStartArray("topK");
                foreach (var t in top)
                {
                    json.WriteStartObject();
                    json.WriteString("value", t.Value);
                    json.WriteNumber("count", t.Count);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
            }

            if (c.Withheld is { } withheld) { json.WriteString("withheld", withheld); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteNumber("durationMs", profile.DurationMs);
        if (profile.Marked is { } marked)
        {
            json.WriteStartArray("marked");
            foreach (var name in marked)
            {
                json.WriteStringValue(name);
            }

            json.WriteEndArray();
        }

        if (profile.MarkedRedacted is { } markedRedacted)
        {
            json.WriteStartArray("markedRedacted");
            foreach (var name in markedRedacted)
            {
                json.WriteStringValue(name);
            }

            json.WriteEndArray();
        }

        json.WriteEndObject();
    }
}
