using System.Buffers;
using System.Text.Json;

namespace Pz.Contracts;

/// <summary>The one writer of <c>change_report.json</c>: indented, LF line endings, a final newline, fixed member
/// order, optional members omitted. The reader is <see cref="ChangeReportReader"/>.</summary>
public static class ChangeReportWriter
{
    public static byte[] Write(ChangeReport report) => Write(report, indented: true);

    /// <summary>The file form is indented and ends with a newline; <paramref name="indented"/> false gives the one
    /// line (no trailing newline) the NDJSON stream carries.</summary>
    public static byte[] Write(ChangeReport report, bool indented)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = indented, NewLine = "\n" }))
        {
            Write(json, report);
        }

        if (indented)
        {
            buffer.Write("\n"u8);
        }

        return buffer.WrittenSpan.ToArray();
    }

    public static void Write(Utf8JsonWriter json, ChangeReport report)
    {
        json.WriteStartObject();
        json.WriteNumber("schema_version", report.SchemaVersion);
        json.WriteString("run_id", report.RunId);
        json.WriteString("project", report.Project);
        json.WriteString("generated_at", report.GeneratedAt);
        if (report.Slice is { } slice) { json.WriteNumber("slice", slice); }
        WriteEffects(json, report.Effects);
        WriteSchema(json, report.Schema);
        WriteData(json, report.Data);
        WritePlan(json, report.Plan);
        if (report.Compare is { } compare) { WriteCompare(json, compare); }
        if (report.Summary is { } summary) { WriteSummary(json, summary); }
        json.WriteEndObject();
    }

    private static void WriteSummary(Utf8JsonWriter json, ChangeSummary summary)
    {
        json.WriteStartObject("summary");
        json.WriteString("headline", summary.Headline);
        json.WriteStartArray("outputs");
        foreach (var o in summary.Outputs)
        {
            json.WriteStartObject();
            json.WriteString("output", o.Output);
            json.WriteString("line", o.Line);
            json.WriteStartArray("columns_added");
            foreach (var c in o.ColumnsAdded)
            {
                json.WriteStartObject();
                json.WriteString("name", c.Name);
                json.WriteString("type", c.Type);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            Strings(json, "columns_removed", o.ColumnsRemoved);
            json.WriteStartArray("types_changed");
            foreach (var t in o.TypesChanged)
            {
                json.WriteStartObject();
                json.WriteString("name", t.Name);
                json.WriteString("from", t.From);
                json.WriteString("to", t.To);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            if (o.Rows is { } rows) { json.WriteNumber("rows", rows); }
            if (o.RealRows is { } real) { json.WriteNumber("real_rows", real); }
            json.WriteString("baseline", o.Baseline);
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();
    }

    private static void WriteEffects(Utf8JsonWriter json, ChangeEffects effects)
    {
        json.WriteStartObject("effects");
        json.WriteStartArray("sinks");
        foreach (var s in effects.Sinks)
        {
            json.WriteStartObject();
            json.WriteString("name", s.Name);
            json.WriteString("output", s.Output);
            json.WriteString("connection", s.Connection);
            json.WriteString("connector", s.Connector);
            json.WriteString("real_target", s.RealTarget);
            json.WriteString("strategy", s.Strategy);
            json.WriteBoolean("replaces_target", s.ReplacesTarget);
            Strings(json, "merge_keys", s.MergeKeys);
            if (s.Duplicates is { } duplicates) { json.WriteString("duplicates", duplicates); }
            if (s.RowsWouldWrite is { } rows) { json.WriteNumber("rows_would_write", rows); }
            json.WriteBoolean("sliced", s.Sliced);
            if (s.SandboxPath is { } path) { json.WriteString("sandbox_path", path); }
            json.WriteString("status", s.Status);
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteStartArray("sources");
        foreach (var s in effects.Sources)
        {
            json.WriteStartObject();
            json.WriteString("name", s.Name);
            json.WriteString("connection", s.Connection);
            json.WriteString("read_shape", s.ReadShape);
            json.WriteNumber("rows_landed", s.RowsLanded);
            if (s.Watermark is { } wm)
            {
                json.WriteStartObject("watermark");
                json.WriteString("column", wm.Column);
                if (wm.From is { } from) { json.WriteString("from", from); }
                if (wm.To is { } to) { json.WriteString("to", to); }
                json.WriteBoolean("sliced", wm.Sliced);
                if (wm.Withheld is { } withheld) { json.WriteString("withheld", withheld); }
                json.WriteEndObject();
            }

            if (s.SyncState is { } sync) { json.WriteString("sync_state", sync); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteStartArray("state_ops");
        foreach (var op in effects.StateOps)
        {
            json.WriteStartObject();
            json.WriteString("op", op.Op);
            json.WriteString("target", op.Target);
            json.WriteBoolean("would_apply", op.WouldApply);
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteStartArray("hash_inputs");
        foreach (var item in effects.HashInputs)
        {
            json.WriteStartObject();
            json.WriteString("kind", item.Kind);
            json.WriteString("node_id", item.NodeId);
            json.WriteString("target", item.Target);
            if (item.Strategy is { } strategy) { json.WriteString("strategy", strategy); }
            if (item.MergeKeys is { } keys) { Strings(json, "merge_keys", keys); }
            if (item.Duplicates is { } duplicates) { json.WriteString("duplicates", duplicates); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();
    }

    private static void WriteSchema(Utf8JsonWriter json, ChangeSchema schema)
    {
        json.WriteStartObject("schema");
        json.WriteStartArray("sinks");
        foreach (var s in schema.Sinks)
        {
            json.WriteStartObject();
            json.WriteString("output", s.Output);
            json.WriteString("connection", s.Connection);
            json.WriteStartArray("columns");
            foreach (var c in s.Columns)
            {
                json.WriteStartObject();
                json.WriteString("name", c.Name);
                json.WriteString("type", c.Type);
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteString("baseline", s.Baseline);
            if (s.Diff is { } diff)
            {
                json.WriteStartObject("diff");
                Strings(json, "added", diff.Added);
                Strings(json, "removed", diff.Removed);
                json.WriteStartArray("type_changed");
                foreach (var t in diff.TypeChanged)
                {
                    json.WriteStartObject();
                    json.WriteString("name", t.Name);
                    json.WriteString("from", t.From);
                    json.WriteString("to", t.To);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                json.WriteEndObject();
            }

            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();
    }

    private static void WriteData(Utf8JsonWriter json, ChangeData data)
    {
        json.WriteStartObject("data");
        json.WriteStartArray("checks");
        foreach (var c in data.Checks)
        {
            json.WriteStartObject();
            json.WriteString("name", c.Name);
            json.WriteString("status", c.Status);
            if (c.Message is { } message) { json.WriteString("message", message); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        if (data.Samples is { } samples)
        {
            json.WriteStartArray("samples");
            foreach (var s in samples)
            {
                json.WriteStartObject();
                json.WriteString("output", s.Output);
                Strings(json, "columns", s.Columns);
                json.WriteStartArray("rows");
                foreach (var row in s.Rows)
                {
                    json.WriteStartArray();
                    foreach (var cell in row) { cell.WriteTo(json); }
                    json.WriteEndArray();
                }

                json.WriteEndArray();
                Strings(json, "redacted", s.Redacted);
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }

        Strings(json, "notes", data.Notes);
        json.WriteEndObject();
    }

    private static void WritePlan(Utf8JsonWriter json, ChangePlan plan)
    {
        json.WriteStartObject("plan");
        json.WriteStartArray("edges");
        foreach (var e in plan.Edges)
        {
            json.WriteStartObject();
            json.WriteString("node", e.Node);
            json.WriteString("real_strategy", e.RealStrategy);
            json.WriteString("sandbox_strategy", e.SandboxStrategy);
            if (e.ReasonCode is { } code) { json.WriteString("reason_code", code); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        if (plan.MemoryBudgetBytes is { } budget) { json.WriteNumber("memory_budget_bytes", budget); }
        json.WriteStartArray("warnings");
        foreach (var w in plan.Warnings)
        {
            json.WriteStartObject();
            json.WriteString("code", w.Code);
            if (w.Node is { } node) { json.WriteString("node", node); }
            json.WriteString("text", w.Text);
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();
    }

    private static void WriteCompare(Utf8JsonWriter json, ChangeCompare compare)
    {
        json.WriteStartObject("compare");
        json.WriteStartArray("sinks");
        foreach (var s in compare.Sinks)
        {
            json.WriteStartObject();
            json.WriteString("output", s.Output);
            json.WriteString("status", s.Status);
            if (s.RealRows is { } real) { json.WriteNumber("real_rows", real); }
            json.WriteNumber("sandbox_rows", s.SandboxRows);
            if (s.RowCountDelta is { } delta) { json.WriteNumber("row_count_delta", delta); }
            if (s.Note is { } note) { json.WriteString("note", note); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteEndObject();
    }

    private static void Strings(Utf8JsonWriter json, string name, IReadOnlyList<string> values)
    {
        json.WriteStartArray(name);
        foreach (var v in values) { json.WriteStringValue(v); }
        json.WriteEndArray();
    }
}

/// <summary>Reads <c>change_report.json</c>. Unknown members are skipped, so a newer writer never breaks a reader.
/// Throws <see cref="JsonException"/> on malformed input.</summary>
public static class ChangeReportReader
{
    public static ChangeReport Read(ReadOnlySpan<byte> utf8Json) =>
        JsonSerializer.Deserialize(utf8Json, PzContractsJsonContext.Default.ChangeReport)
            ?? throw new JsonException("change_report.json is empty");

    public static ChangeReport Read(string json) =>
        JsonSerializer.Deserialize(json, PzContractsJsonContext.Default.ChangeReport)
            ?? throw new JsonException("change_report.json is empty");

    /// <summary>The report a sandbox run wrote, or null when <paramref name="path"/> does not exist.</summary>
    public static ChangeReport? ReadFile(string path) =>
        File.Exists(path) ? Read(File.ReadAllBytes(path)) : null;
}
