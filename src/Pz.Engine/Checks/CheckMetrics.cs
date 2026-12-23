using System.Globalization;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Loading;

namespace Pz.Engine.Checks;

/// <summary>What each check type measures, in which unit and against which bound: the one table both
/// <see cref="CheckExecutor"/> (a run's <c>observed</c>) and the analysis manifest (<c>check</c>) read, so a reader
/// sees the same metric before and after a run.</summary>
public static class CheckMetrics
{
    /// <summary>The metric, unit and bound of a check of <paramref name="def"/>'s type. An unknown type has none.</summary>
    public static (string Metric, string Unit, FactBound Bound) Of(CheckNodeDef def)
    {
        ArgumentNullException.ThrowIfNull(def);
        var options = def.Check.Options;
        return def.Check.Type switch
        {
            "not_null" => (CheckObserved.MetricNullRows, CheckObserved.UnitRows, new FactBound { Max = 0 }),
            "unique" => (CheckObserved.MetricDuplicateKeys, CheckObserved.UnitKeys, new FactBound { Max = 0 }),
            "row_count" => (CheckObserved.MetricRowCount, CheckObserved.UnitRows,
                new FactBound { Min = Bound(options, "min"), Max = Bound(options, "max") }),
            "freshness" => (CheckObserved.MetricAgeSeconds, CheckObserved.UnitSeconds, new FactBound
            {
                Max = options.TryGetValue("max_age", out var raw) && raw is not null
                    && DurationParser.TryParse(raw.ToString()!, out var maxAge) ? (long)maxAge.TotalSeconds : null,
            }),
            "accepted_values" => (CheckObserved.MetricUnexpectedRows, CheckObserved.UnitRows, new FactBound { Max = 0 }),
            "custom_sql" => (CheckObserved.MetricViolatingRows, CheckObserved.UnitRows, new FactBound { Max = 0 }),
            _ => ("", "", new FactBound()),
        };
    }

    /// <summary>The check as the analysis manifest shows it.</summary>
    public static ManifestCheck Describe(CheckNodeDef def)
    {
        ArgumentNullException.ThrowIfNull(def);
        var (metric, unit, bound) = Of(def);
        return new ManifestCheck
        {
            Type = def.Check.Type, Columns = [.. def.Check.Columns], Metric = metric, Unit = unit, Bound = bound,
            Severity = def.Warn ? "warn" : "error", Blocks = def.BlocksSinks,
        };
    }

    private static long? Bound(IReadOnlyDictionary<string, object?> options, string key) =>
        options.TryGetValue(key, out var value) && value is not null
            ? Convert.ToInt64(value, CultureInfo.InvariantCulture)
            : null;
}
