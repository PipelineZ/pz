using System.Globalization;
using Pz.Contracts;

namespace Pz.Cli.Rendering;

/// <summary>The console form of a sandbox run's change report: the headline and one summary line per output, then
/// four short blocks, one line per item. Pure text over
/// the Contracts type, so nothing in Pz.Host needs a console. The report is information: a difference listed here is
/// never an error.</summary>
internal static class ChangeReportText
{
    internal static IReadOnlyList<string> Lines(ChangeReport report)
    {
        var lines = new List<string>();
        if (report.Summary is { } summary)
        {
            lines.Add(summary.Headline);
            lines.AddRange(summary.Outputs.Select(o => $"  {o.Line}"));
        }

        lines.Add("Effects");
        foreach (var sink in report.Effects.Sinks)
        {
            var how = sink.Strategy == "merge" && sink.MergeKeys.Count > 0
                ? $"merge on [{string.Join(", ", sink.MergeKeys)}]"
                : sink.ReplacesTarget ? "replace" : sink.Strategy;
            var rows = sink.RowsWouldWrite is { } n
                ? $"would write {n.ToString(CultureInfo.InvariantCulture)} rows (sliced)"
                : $"not written ({sink.Status})";
            lines.Add($"  sink    {sink.Name}  {how}  {rows}  real target: {sink.RealTarget}");
        }

        foreach (var source in report.Effects.Sources)
        {
            var line = $"  source  {source.Name}  {source.RowsLanded.ToString(CultureInfo.InvariantCulture)} rows landed  {source.ReadShape}";
            if (source.Watermark is { } wm)
            {
                line += wm.Withheld is not null
                    ? $"  watermark {wm.Column}  (withheld: the column is marked) (sliced)"
                    : $"  watermark {wm.Column}  {wm.From ?? "none"} -> {wm.To ?? "unchanged"} (sliced)";
            }

            lines.Add(line);
        }

        foreach (var op in report.Effects.StateOps)
        {
            lines.Add($"  state   {op.Op}  {op.Target}  {(op.WouldApply ? "would apply" : "nothing to apply")}");
        }

        lines.Add("Schema");
        foreach (var sink in report.Schema.Sinks)
        {
            if (sink.Diff is { } diff)
            {
                var changes = new List<string>();
                changes.AddRange(diff.Added.Select(a => $"+{a}"));
                changes.AddRange(diff.Removed.Select(r => $"-{r}"));
                changes.AddRange(diff.TypeChanged.Select(t => $"~{t.Name} ({t.From} -> {t.To})"));
                lines.Add($"  schema  {sink.Output}  {(changes.Count == 0 ? "unchanged" : string.Join(", ", changes))}");
            }
            else
            {
                lines.Add($"  schema  {sink.Output}  {sink.Columns.Count} columns (no recorded schema: " +
                    string.Join(", ", sink.Columns.Select(c => $"{c.Name} {c.Type}")) + ")");
            }
        }

        lines.Add("Data");
        foreach (var check in report.Data.Checks)
        {
            lines.Add($"  check   {check.Name}  {check.Status}" + (check.Message is { } m ? $"  {m}" : ""));
        }

        foreach (var sample in report.Data.Samples ?? [])
        {
            lines.Add($"  sample  {sample.Output}  {sample.Rows.Count} rows of [{string.Join(", ", sample.Columns)}]");
        }

        foreach (var note in report.Data.Notes)
        {
            lines.Add($"  note    {note}");
        }

        if (report.Compare is { } compare)
        {
            foreach (var sink in compare.Sinks)
            {
                var detail = sink.Status == "ok"
                    ? $"real {sink.RealRows} rows, sandbox {sink.SandboxRows} rows, delta {sink.RowCountDelta:+#;-#;0}"
                    : $"{sink.Status}{(sink.Note is { } n ? $": {n}" : "")}";
                lines.Add($"  compare {sink.Output}  {detail}");
            }
        }

        lines.Add("Plan");
        foreach (var edge in report.Plan.Edges)
        {
            lines.Add($"  edge    {edge.Node}  real {edge.RealStrategy}, sandbox {edge.SandboxStrategy}");
        }

        foreach (var warning in report.Plan.Warnings)
        {
            lines.Add($"  warning {warning.Code}  {warning.Text}");
        }

        return lines;
    }
}
