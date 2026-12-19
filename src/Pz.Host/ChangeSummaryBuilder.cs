using Pz.Contracts;

namespace Pz.Host;

/// <summary>The human reading of a change report: one line per sink output and a headline. Pure over the report's
/// own sections (schema, effects, compare), so it can never feed the effects hash.</summary>
internal static class ChangeSummaryBuilder
{
    internal static ChangeSummary Build(
        IReadOnlyList<ChangeSinkSchema> schemas, IReadOnlyList<ChangeSinkEffect> effects, ChangeCompare? compare)
    {
        var outputs = new List<ChangeSummaryOutput>();
        for (var i = 0; i < schemas.Count; i++)
        {
            var schema = schemas[i];
            var effect = effects.FirstOrDefault(e =>
                string.Equals(e.Output, schema.Output, StringComparison.Ordinal) &&
                string.Equals(e.Connection, schema.Connection, StringComparison.Ordinal));
            var real = compare?.Sinks.FirstOrDefault(s =>
                string.Equals(s.Output, schema.Output, StringComparison.Ordinal) && s.RealRows is not null)?.RealRows;
            outputs.Add(Output(schema, effect, real));
        }

        return new ChangeSummary { Headline = Headline(outputs, schemas), Outputs = outputs };
    }

    private static ChangeSummaryOutput Output(ChangeSinkSchema schema, ChangeSinkEffect? effect, long? realRows)
    {
        var types = schema.Columns.ToDictionary(c => c.Name, c => c.Type, StringComparer.Ordinal);
        var added = schema.Diff is null
            ? []
            : schema.Diff.Added.Select(n => new NodeColumn { Name = n, Type = types[n] }).ToList();
        var removed = schema.Diff?.Removed ?? [];
        var changed = schema.Diff?.TypeChanged ?? [];
        var rows = effect?.RowsWouldWrite;

        var parts = new List<string>();
        if (schema.Columns.Count == 0)
        {
            parts.Add($"not produced (sandbox write {effect?.Status ?? "skipped"})");
        }
        else if (schema.Diff is null)
        {
            parts.Add($"no recorded schema to compare with; writes {schema.Columns.Count} {(schema.Columns.Count == 1 ? "column" : "columns")}");
        }
        else if (added.Count == 0 && removed.Count == 0 && changed.Count == 0)
        {
            parts.Add($"same {schema.Columns.Count} {(schema.Columns.Count == 1 ? "column" : "columns")}");
        }
        else
        {
            if (added.Count > 0)
            {
                parts.Add("adds " + string.Join(", ", added.Select(c => $"{c.Name} ({c.Type})")));
            }

            if (removed.Count > 0)
            {
                parts.Add("removes " + string.Join(", ", removed));
            }

            if (changed.Count > 0)
            {
                parts.Add("changes " + string.Join(", ", changed.Select(c => $"{c.Name} ({c.From} to {c.To})")));
            }
        }

        var line = $"{schema.Output}: {string.Join("; ", parts)}";
        if (rows is { } count)
        {
            line += $"; {count} {(count == 1 ? "row" : "rows")}" + (realRows is { } r ? $" (real {r})" : "");
        }
        else if (realRows is { } onlyReal)
        {
            line += $"; real {onlyReal} {(onlyReal == 1 ? "row" : "rows")}";
        }

        return new ChangeSummaryOutput
        {
            Output = schema.Output,
            Line = line,
            ColumnsAdded = added,
            ColumnsRemoved = removed,
            TypesChanged = changed,
            Rows = rows,
            RealRows = realRows,
            Baseline = schema.Baseline,
        };
    }

    private static string Headline(IReadOnlyList<ChangeSummaryOutput> outputs, IReadOnlyList<ChangeSinkSchema> schemas)
    {
        if (outputs.Count == 0)
        {
            return "no sink outputs";
        }

        var absent = 0;
        var unknown = 0;
        var shape = 0;
        var same = 0;
        for (var i = 0; i < outputs.Count; i++)
        {
            var o = outputs[i];
            if (schemas[i].Columns.Count == 0) { absent++; }
            else if (o.Baseline == "none") { unknown++; }
            else if (o.ColumnsAdded.Count + o.ColumnsRemoved.Count + o.TypesChanged.Count > 0) { shape++; }
            else { same++; }
        }

        var parts = new List<string>();
        if (shape > 0)
        {
            parts.Add($"{shape} of {outputs.Count} output{(outputs.Count == 1 ? "" : "s")} change{(shape == 1 ? "s" : "")} shape");
        }

        if (same > 0)
        {
            parts.Add($"{same} {(same == 1 ? "keeps" : "keep")} the same columns");
        }

        if (unknown > 0)
        {
            parts.Add($"{unknown} {(unknown == 1 ? "has" : "have")} no recorded schema to compare with");
        }

        if (absent > 0)
        {
            parts.Add($"{absent} not produced");
        }

        return string.Join("; ", parts);
    }
}
