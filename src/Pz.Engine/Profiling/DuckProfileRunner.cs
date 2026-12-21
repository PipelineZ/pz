using System.Globalization;
using System.Text;
using Apache.Arrow;
using Pz.Contracts;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Engine.Profiling;

/// <summary>The DuckDB implementation of <see cref="IProfileRunner"/>. Basic is one aggregate scan (row count and each
/// column's non-null count). Full adds <c>SUMMARIZE</c> over the same projection (min, max, approximate distinct, mean,
/// median) and one grouped statement for the most frequent values of the low-cardinality columns. Every value that
/// is a cell value (min, max, median, frequent values) is cut to <see cref="MaxValueChars"/> characters and withheld
/// for a column marked <c>redact: true</c>, which is never selected for them at all.</summary>
public sealed class DuckProfileRunner : IProfileRunner
{
    public const int MaxValueChars = 64;

    public async Task<NodeProfile> RunAsync(ProfileRequest request, CancellationToken ct)
    {
        var (duck, relation, spec, settings, redacted) = request;
        var secrets = request.Secrets;
        var full = spec.Mode == ProfileMode.Full;
        var mode = full ? NodeProfile.ModeFull : NodeProfile.ModeBasic;

        var described = await StagedColumns.DescribeAsync(duck, relation, ct).ConfigureAwait(false);
        var chosen = Choose(described, spec);
        string? reason = null;
        if (chosen.Count > ProfileSettings.MaxColumns)
        {
            chosen = chosen.Take(ProfileSettings.MaxColumns).ToList();
            reason = "column_cap";
        }

        var total = await duck.ScalarAsync<long>($"select count(*) from {relation}", ct).ConfigureAwait(false);
        if (full && spec.Sample is null && total > settings.EffectiveMaxRows)
        {
            return new NodeProfile
            {
                Status = NodeProfile.StatusSkipped, Reason = "row_cap", Mode = mode, RowCount = total,
            };
        }

        var sampled = spec.Sample is { } n && total > n;
        var source = sampled ? $"(select * from {relation} using sample {spec.Sample} rows)" : relation;
        var names = chosen.Select(c => c.Name).ToList();

        var (scanned, nulls) = await CountAsync(duck, source, names, ct).ConfigureAwait(false);
        var stats = full && names.Count > 0
            ? await SummarizeAsync(duck, source, names, ct).ConfigureAwait(false)
            : new Dictionary<string, Summary>(StringComparer.Ordinal);
        var withheld = new HashSet<string>(redacted, StringComparer.OrdinalIgnoreCase);
        var top = full
            ? await TopValuesAsync(duck, source, chosen, stats, withheld, spec, secrets, ct).ConfigureAwait(false)
            : [];

        var columns = new List<NodeProfileColumn>(chosen.Count);
        for (var i = 0; i < chosen.Count; i++)
        {
            var (name, type) = chosen[i];
            var column = new NodeProfileColumn
            {
                Name = name, Type = type, NullCount = nulls[i],
                NullPct = scanned > 0 ? Math.Round(nulls[i] * 100.0 / scanned, 4) : null,
            };
            if (full && stats.TryGetValue(name, out var s))
            {
                column = column with { ApproxDistinct = s.ApproxUnique };
                if (withheld.Contains(name))
                {
                    column = column with { Withheld = NodeProfileColumn.WithheldRedacted };
                }
                else if (!StagedColumns.IsComposite(type) && !IsBlob(type))
                {
                    // Masked whole, then cut. A column where any value held a run secret loses its mean too:
                    // it is derived from the values that were masked.
                    var (min, max, p50) = (Mask(s.Min, secrets), Mask(s.Max, secrets), Mask(s.P50, secrets));
                    var topK = top.GetValueOrDefault(name);
                    var touched = min != s.Min || max != s.Max || p50 != s.P50 || Mask(s.Avg, secrets) != s.Avg
                        || (topK?.Any(t => t.Value.Contains(SecretMark, StringComparison.Ordinal)) ?? false);
                    column = column with
                    {
                        Min = Cut(min), Max = Cut(max), P50 = Cut(p50),
                        Mean = !touched && double.TryParse(s.Avg, NumberStyles.Float, CultureInfo.InvariantCulture, out var mean)
                            && double.IsFinite(mean) ? mean : null,
                        TopK = topK,
                    };
                }
            }

            columns.Add(column);
        }

        return new NodeProfile
        {
            Status = NodeProfile.StatusComputed, Reason = reason, Mode = mode, RowCount = total,
            Sampled = sampled ? true : null, Columns = columns,
        };
    }

    private static List<(string Name, string Type)> Choose(IReadOnlyList<(string Name, string Type)> all, ProfileSpec spec)
    {
        IEnumerable<(string Name, string Type)> chosen = all;
        if (spec.Columns is { } only)
        {
            chosen = chosen.Where(c => only.Contains(c.Name, StringComparer.OrdinalIgnoreCase));
        }

        if (spec.Exclude is { } drop)
        {
            chosen = chosen.Where(c => !drop.Contains(c.Name, StringComparer.OrdinalIgnoreCase));
        }

        return chosen.ToList();
    }

    private static string Projection(IEnumerable<string> names) =>
        string.Join(", ", names.Select(ArrowInterop.QuoteIdentifier));

    private static async Task<(long Scanned, long[] Nulls)> CountAsync(IDuckSession duck, string source,
        IReadOnlyList<string> names, CancellationToken ct)
    {
        var select = new StringBuilder("select count(*)::bigint");
        foreach (var name in names)
        {
            select.Append(", count(").Append(ArrowInterop.QuoteIdentifier(name)).Append(")::bigint");
        }

        select.Append(" from ").Append(source);
        await foreach (var batch in duck.QueryArrowAsync(select.ToString(), ct: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                var scanned = ((Int64Array)batch.Column(0)).GetValue(0) ?? 0;
                var nulls = new long[names.Count];
                for (var i = 0; i < nulls.Length; i++)
                {
                    nulls[i] = scanned - (((Int64Array)batch.Column(i + 1)).GetValue(0) ?? 0);
                }

                return (scanned, nulls);
            }
        }

        return (0, new long[names.Count]);
    }

    private sealed record Summary(string? Min, string? Max, long? ApproxUnique, string? Avg, string? P50);

    private static async Task<Dictionary<string, Summary>> SummarizeAsync(IDuckSession duck, string source,
        IReadOnlyList<string> names, CancellationToken ct)
    {
        var result = new Dictionary<string, Summary>(StringComparer.Ordinal);
        var sql = "select column_name::varchar, min::varchar, max::varchar, approx_unique::bigint, avg::varchar, " +
            $"q50::varchar from (summarize select {Projection(names)} from {source})";
        await foreach (var batch in duck.QueryArrowAsync(sql, ct: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                var name = (StringArray)batch.Column(0);
                var min = (StringArray)batch.Column(1);
                var max = (StringArray)batch.Column(2);
                var distinct = (Int64Array)batch.Column(3);
                var avg = (StringArray)batch.Column(4);
                var p50 = (StringArray)batch.Column(5);
                for (var r = 0; r < batch.Length; r++)
                {
                    result[name.GetString(r)] = new Summary(min.GetString(r), max.GetString(r), distinct.GetValue(r),
                        avg.GetString(r), p50.GetString(r));
                }
            }
        }

        return result;
    }

    /// <summary>The most frequent values of each column that is not withheld, not nested and has at most
    /// <see cref="ProfileSpec.TopKMaxDistinct"/> distinct values, in one statement. Ties break on the value, so the
    /// order is stable.</summary>
    private static async Task<Dictionary<string, IReadOnlyList<NodeProfileTopValue>>> TopValuesAsync(IDuckSession duck,
        string source, IReadOnlyList<(string Name, string Type)> chosen, Dictionary<string, Summary> stats,
        HashSet<string> withheld, ProfileSpec spec, RunSecrets? secrets, CancellationToken ct)
    {
        var result = new Dictionary<string, IReadOnlyList<NodeProfileTopValue>>(StringComparer.Ordinal);
        if (spec.TopK <= 0)
        {
            return result;
        }

        var eligible = chosen
            .Where(c => !withheld.Contains(c.Name) && !StagedColumns.IsComposite(c.Type) && !IsBlob(c.Type)
                && stats.TryGetValue(c.Name, out var s) && s.ApproxUnique is > 0 && s.ApproxUnique <= spec.TopKMaxDistinct)
            .Select(c => c.Name)
            .ToList();
        if (eligible.Count == 0)
        {
            return result;
        }

        var branches = eligible.Select((name, i) =>
        {
            var q = ArrowInterop.QuoteIdentifier(name);
            return $"(select {i} as i, {q}::varchar as v, count(*)::bigint as n from {source} where {q} is not null " +
                $"group by 2 order by 3 desc, 2 limit {spec.TopK})";
        });
        await foreach (var batch in duck.QueryArrowAsync(string.Join(" union all ", branches) + " order by 1, 3 desc, 2",
            ct: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                var index = (Int32Array)batch.Column(0);
                var value = (StringArray)batch.Column(1);
                var count = (Int64Array)batch.Column(2);
                for (var r = 0; r < batch.Length; r++)
                {
                    var name = eligible[index.GetValue(r) ?? 0];
                    var list = result.TryGetValue(name, out var existing) ? (List<NodeProfileTopValue>)existing : [];
                    list.Add(new NodeProfileTopValue { Value = Cut(Mask(value.GetString(r), secrets)) ?? "", Count = count.GetValue(r) ?? 0 });
                    result[name] = list;
                }
            }
        }

        return result;
    }

    private static bool IsBlob(string type) => string.Equals(type, "BLOB", StringComparison.OrdinalIgnoreCase);

    /// <summary>What <see cref="NativeStatementRedactor.MaskSecrets"/> puts in place of a secret.</summary>
    private const string SecretMark = "***";

    /// <summary>The whole value with every run secret masked. Always before <see cref="Cut"/>: a secret longer than
    /// the cut, or one across it, would otherwise no longer match and leak in part.</summary>
    private static string? Mask(string? value, RunSecrets? secrets) =>
        value is null || secrets is null ? value : NativeStatementRedactor.MaskSecrets(value, secrets);

    private static string? Cut(string? value)
    {
        if (value is null || value.Length <= MaxValueChars)
        {
            return value;
        }

        var cut = char.IsHighSurrogate(value[MaxValueChars - 1]) ? MaxValueChars - 1 : MaxValueChars;
        return value[..cut];
    }
}
