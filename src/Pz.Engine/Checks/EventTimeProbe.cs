using System.Globalization;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Preview;

namespace Pz.Engine.Checks;

/// <summary>The newest value of a date or timestamp column of a staging relation, with the row counts it was taken over:
/// what a freshness check reports as <c>latest</c> and a sink as its <c>dataAsOf</c>. Whether the value may be recorded
/// is decided on the column before anything is read (<see cref="CheckSampleMask.WithholdsReference"/>, the strictest
/// reader): a withheld column is only counted, so its values never reach this process. The value is read as epoch
/// microseconds (a naive TIMESTAMP as UTC) or, for a DATE, as its ISO text, and formatted here.</summary>
internal static class EventTimeProbe
{
    /// <summary>The probe's answer. <see cref="Latest"/> and <see cref="LatestUtc"/> are null when withheld, when the
    /// column has no non-null value, or with a <see cref="Problem"/> (the column is not in the relation, or not a date
    /// or timestamp).</summary>
    internal sealed record Result(long Rows, long NonNull, string? Latest, DateTime? LatestUtc, bool Withheld, string? Problem);

    private static readonly HashSet<string> Timestamps = new(StringComparer.Ordinal)
    {
        "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS",
    };

    public static async Task<Result> RunAsync(
        RunContext ctx, string pipeline, string reference, string relation, CancellationToken ct)
    {
        var described = await PreviewSampler.QueryStringsAsync(ctx.Duck,
            $"select column_name, column_type from (describe select * from {relation})", ct).ConfigureAwait(false);
        var columns = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var row in described)
        {
            columns.TryAdd(row[0]!, row[1] ?? "");
        }

        string? root;
        var withheld = false;
        if (ctx.CheckSamples is { } mask)
        {
            withheld = mask.WithholdsReference(pipeline, reference, columns, out root);
        }
        else
        {
            // No mask means nothing is known about what the project marks: count, never read the value.
            root = columns.Keys.FirstOrDefault(c => string.Equals(c, reference, StringComparison.OrdinalIgnoreCase));
            withheld = true;
        }

        if (root is null)
        {
            var count = await ctx.Duck.ScalarAsync<long>($"select count(*) from {relation}", ct).ConfigureAwait(false);
            return new Result(count, 0, null, null, withheld, $"column '{reference}' is not in what was written");
        }

        var type = columns[root].Trim().ToUpperInvariant();
        var column = ArrowInterop.QuoteIdentifier(root);
        var isDate = type == "DATE";
        var temporal = isDate || Timestamps.Contains(type);
        // A withheld or unusable column is counted only: max() is never selected.
        // A bare NULL is DuckDB's NULL type, which the string reader does not take: typed as varchar.
        var latestExpr = withheld || !temporal ? "cast(null as varchar)"
            : isDate ? $"cast(max({column}) as varchar)"
            : type is "TIMESTAMP" or "TIMESTAMP WITH TIME ZONE" ? $"cast(epoch_us(max({column})) as varchar)"
            : $"cast(epoch_us(cast(max({column}) as timestamp)) as varchar)";
        var rows = await PreviewSampler.QueryStringsAsync(ctx.Duck,
            $"select cast(count(*) as varchar), cast(count({column}) as varchar), {latestExpr} from {relation}", ct)
            .ConfigureAwait(false);
        var total = long.Parse(rows[0][0]!, CultureInfo.InvariantCulture);
        var nonNull = long.Parse(rows[0][1]!, CultureInfo.InvariantCulture);
        if (!temporal)
        {
            return new Result(total, nonNull, null, null, withheld, $"column '{root}' is {type}, not a date or timestamp");
        }

        if (withheld || rows[0][2] is not { } raw)
        {
            return new Result(total, nonNull, null, null, withheld, null);
        }

        DateTime latestUtc;
        string latest;
        if (isDate)
        {
            // A DATE outside 0001-9999 (or infinity) has no ISO form .NET can hold: no value rather than a wrong one.
            if (!DateOnly.TryParseExact(raw, Pz.Contracts.DataFactsJson.DateFormat, CultureInfo.InvariantCulture,
                    DateTimeStyles.None, out var date))
            {
                return new Result(total, nonNull, null, null, false, null);
            }

            latestUtc = date.ToDateTime(TimeOnly.MinValue, DateTimeKind.Utc);
            latest = date.ToString(Pz.Contracts.DataFactsJson.DateFormat, CultureInfo.InvariantCulture);
        }
        else
        {
            if (!long.TryParse(raw, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var micros)
                || micros < (DateTime.MinValue - DateTime.UnixEpoch).Ticks / 10
                || micros > (DateTime.MaxValue - DateTime.UnixEpoch).Ticks / 10)
            {
                return new Result(total, nonNull, null, null, false, null);
            }

            latestUtc = DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks(micros * 10), DateTimeKind.Utc);
            latest = Pz.Contracts.DataFactsJson.Timestamp(new DateTimeOffset(latestUtc));
        }

        // A run secret inside the text would be masked in place, which would leave a wrong time: the fact is withheld
        // whole instead.
        if (ctx.Secrets is { } secrets && NativeStatementRedactor.MaskSecrets(latest, secrets) != latest)
        {
            return new Result(total, nonNull, null, null, true, null);
        }

        return new Result(total, nonNull, latest, latestUtc, false, null);
    }
}
