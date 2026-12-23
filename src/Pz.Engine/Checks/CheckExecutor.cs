using System.Globalization;
using Apache.Arrow;
using Pz.Connectors.Abstractions.Batches;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.Preview;

namespace Pz.Engine.Checks;

/// <summary>
/// Executes a Check node's SQL against its owning pipeline's staging relation (see
/// <see cref="CheckNodeDef"/> — the pipeline is already materialized by the time this runs,
/// since a check node depends on its pipeline node and the dispatcher runs dependencies first).
/// <c>RowsMoved</c> on the returned <see cref="NodeResult"/> is the violation count (0 on pass).
/// A failing check surfaces <see cref="PzErrorCode.CheckFailed"/> (PZ0510) naming the violation
/// count plus up to 5 sample offending rows, read from the first <c>QueryArrowAsync</c> batch of
/// the same predicate that counted them — no second query shape per check type, no JSON-extension
/// dependency.
/// </summary>
public sealed class CheckExecutor : INodeExecutor
{
    public async Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct)
    {
        var result = await ExecuteCheckAsync(node, ctx, ct).ConfigureAwait(false);
        // severity: warn -- violations are reported, the node succeeds. A check that could not run at all (a
        // malformed custom_sql throws, never reaching here) still fails.
        return result is { Status: NodeStatus.Failed, Error: { } error } && ((CheckNodeDef)node.Definition).Warn
            ? result with { Status = NodeStatus.Success, Error = null, Warning = error.Message }
            : result;
    }

    private static async Task<NodeResult> ExecuteCheckAsync(DagNode node, RunContext ctx, CancellationToken ct)
    {
        var def = (CheckNodeDef)node.Definition;
        var check = def.Check;
        var relation = $"staging.{ArrowInterop.QuoteQualified(def.PipelineName)}";

        return check.Type switch
        {
            "not_null" => await RunNotNullAsync(node, ctx, def, relation, ct).ConfigureAwait(false),
            "unique" => await RunUniqueAsync(node, ctx, def, relation, ct).ConfigureAwait(false),
            "row_count" => await RunRowCountAsync(node, ctx.Duck, def, relation, ct).ConfigureAwait(false),
            "freshness" => await RunFreshnessAsync(node, ctx, def, relation, ct).ConfigureAwait(false),
            "accepted_values" => await RunAcceptedValuesAsync(node, ctx, def, relation, ct).ConfigureAwait(false),
            "custom_sql" => await RunCustomSqlAsync(node, ctx, def, ct).ConfigureAwait(false),
            _ => UnknownType(node, check.Type),
        };
    }

    /// <summary>The statement a check counts its violations with, as <c>pz compile</c> shows it: the same text the
    /// executor runs for every type but <c>freshness</c>, whose cut-off is the run's start time minus
    /// <c>max_age</c> and is shown as an expression of <c>now()</c>.</summary>
    public static string CountQuery(CheckNodeDef def)
    {
        ArgumentNullException.ThrowIfNull(def);
        var relation = $"staging.{ArrowInterop.QuoteQualified(def.PipelineName)}";
        var check = def.Check;
        switch (check.Type)
        {
            case "not_null":
                return $"select count(*) from {relation} where {NotNullPredicate(def)}";
            case "unique":
                return $"select count(*) from ({UniqueGroups(def, relation)}) q";
            case "row_count":
                return $"select count(*) from {relation}";
            case "freshness":
                var column = ArrowInterop.QuoteQualified(check.Columns[0]);
                var maxAge = check.Options["max_age"]!.ToString()!;
                return $"select count(*) from (select max({column}) as m from {relation}) q " +
                    $"where q.m is null or q.m < now() - interval {ArrowInterop.QuoteLiteral(maxAge)}";
            case "accepted_values":
                return $"select count(*) from {relation} where {AcceptedValuesPredicate(def)}";
            case "custom_sql":
                return $"select count(*) from ({CustomSql(def)}) q";
            default:
                return "";
        }
    }

    private static string NotNullPredicate(CheckNodeDef def) =>
        string.Join(" or ", def.Check.Columns.Select(c => $"{ArrowInterop.QuoteQualified(c)} is null"));

    private static string UniqueGroups(CheckNodeDef def, string relation)
    {
        var columns = string.Join(", ", def.Check.Columns.Select(ArrowInterop.QuoteQualified));
        return $"select {columns} from {relation} group by {columns} having count(*) > 1";
    }

    private static string AcceptedValuesPredicate(CheckNodeDef def)
    {
        var column = ArrowInterop.QuoteQualified(def.Check.Columns[0]);
        var values = (List<object?>)def.Check.Options["values"]!;
        return $"{column} is not null and {column} not in ({string.Join(", ", values.Select(FormatLiteral))})";
    }

    private static string CustomSql(CheckNodeDef def) =>
        def.Check.Options["sql"]!.ToString()!.TrimEnd().TrimEnd(';').TrimEnd();

    /// <summary>violations = count of rows where any listed column is null.</summary>
    private static async Task<NodeResult> RunNotNullAsync(
        DagNode node, RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var duck = ctx.Duck;
        var predicate = NotNullPredicate(def);
        var (violations, total) = await CountsAsync(duck,
            $"select count(*) filter (where {predicate}), count(*) from {relation}", ct).ConfigureAwait(false);
        var observed = Zero(CheckObserved.MetricNullRows, CheckObserved.UnitRows, violations, total);

        if (violations == 0)
        {
            return Pass(node, observed);
        }

        // The sample query itself is skipped when opted out -- not
        // just its rendering -- so no per-row data is ever read off the failing predicate, let alone
        // formatted into the message that run_results.json/NDJSON both derive from.
        if (!def.SampleValues)
        {
            return FailSuppressed(node, def, violations, observed);
        }

        var rows = await RowProjectionAsync(ctx, def, relation, ct).ConfigureAwait(false);
        if (rows is null)
        {
            return FailSuppressed(node, def, violations, observed, SamplesWithheld);
        }

        var sample = await SampleAsync(duck, $"select {rows} from {relation} where {predicate} limit 5", ct)
            .ConfigureAwait(false);
        return Fail(node, def, violations, sample, observed);
    }

    /// <summary>violations = count of key groups with count(*) &gt; 1. Uses an explicit
    /// <c>group by &lt;cols&gt;</c> (not <c>group by all</c>) for engine-version safety.</summary>
    private static async Task<NodeResult> RunUniqueAsync(
        DagNode node, RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var duck = ctx.Duck;
        var dupeGroups = UniqueGroups(def, relation);
        var (violations, total) = await CountsAsync(duck,
            $"select (select count(*) from ({dupeGroups}) q), (select count(*) from {relation})", ct).ConfigureAwait(false);
        var observed = Zero(CheckObserved.MetricDuplicateKeys, CheckObserved.UnitKeys, violations, total);

        if (violations == 0)
        {
            return Pass(node, observed);
        }

        if (!def.SampleValues)
        {
            return FailSuppressed(node, def, violations, observed);
        }

        var keys = await ReferenceProjectionAsync(ctx, def, relation, ct).ConfigureAwait(false);
        if (keys is null)
        {
            return FailSuppressed(node, def, violations, observed, SamplesWithheld);
        }

        var groupBy = string.Join(", ", def.Check.Columns.Select(ArrowInterop.QuoteQualified));
        var sample = await SampleAsync(duck,
            $"select {keys} from {relation} group by {groupBy} having count(*) > 1 limit 5", ct).ConfigureAwait(false);
        return Fail(node, def, violations, sample, observed);
    }

    /// <summary>options {min?, max?} (absent = unbounded); violations = 1 when count(*) falls
    /// outside [min, max]. There is no per-row sample for this check type -- the "sample" is a
    /// short description of the actual count against the violated bound.</summary>
    private static async Task<NodeResult> RunRowCountAsync(
        DagNode node, IDuckSession duck, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var count = await duck.ScalarAsync<long>($"select count(*) from {relation}", ct).ConfigureAwait(false);
        var bound = new FactBound { Min = ParseBound(def.Check.Options, "min"), Max = ParseBound(def.Check.Options, "max") };
        var observed = new CheckObserved
        {
            Metric = CheckObserved.MetricRowCount, Unit = CheckObserved.UnitRows, Value = count, Bound = bound,
            Passed = bound.Holds(count),
        };

        if (observed.Passed)
        {
            return Pass(node, observed);
        }

        return Fail(node, def, 1, $"row_count={count}", observed);
    }

    /// <summary>violations = 1 when max(column) is null (no rows -- emptiness
    /// IS staleness) or older than now - max_age; `now` comes exclusively from
    /// <see cref="RunContext.EffectiveTime"/> so tests drive a fake clock. Like row_count, the
    /// "sample" is a bound description, never per-row data, so SampleValues does not apply. Option
    /// shapes (exactly one column, parseable positive max_age) are loader-guaranteed (PZ0113).</summary>
    private static async Task<NodeResult> RunFreshnessAsync(
        DagNode node, RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var column = ArrowInterop.QuoteQualified(def.Check.Columns[0]);
        var maxAgeRaw = def.Check.Options["max_age"]!.ToString()!;
        DurationParser.TryParse(maxAgeRaw, out var maxAge);
        var cutoff = ctx.EffectiveTime.GetUtcNow().UtcDateTime - maxAge;
        var cutoffLiteral = cutoff.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

        var violations = await ctx.Duck.ScalarAsync<long>(
            $"select count(*) from (select max({column}) as m from {relation}) q " +
            $"where q.m is null or q.m < timestamp '{cutoffLiteral}'", ct).ConfigureAwait(false);
        var observed = await FreshnessObservedAsync(ctx, def, relation, maxAge, violations == 0, ct).ConfigureAwait(false);

        if (violations == 0)
        {
            return Pass(node, observed);
        }

        // While the project marks or hides anything the newest value is not printed at all, as a custom_sql check's
        // sample is not: a renamed copy of a marked column carries no mark, and the message reaches every reader.
        var maxText = ctx.CheckSamples is { } mask && (mask.WithholdsAnything
                || mask.WithholdsReference(def.PipelineName, def.Check.Columns[0],
                    ByName(await RelationColumnsAsync(ctx.Duck, relation, ct).ConfigureAwait(false)), out _))
            ? PreviewSampler.Redacted
            : await ctx.Duck.ScalarAsync<string>(
                $"select coalesce(cast(max({column}) as varchar), 'null (no rows or all-null column)') from {relation}", ct)
                .ConfigureAwait(false);
        return Fail(node, def, 1, $"max({def.Check.Columns[0]})={maxText}, max_age={maxAgeRaw}", observed);
    }

    /// <summary>A freshness check's age: the run's time minus the newest value, in whole seconds, and that value. Both are
    /// withheld when the column is (see <see cref="EventTimeProbe"/>). A probe that fails (a value DuckDB cannot turn
    /// into epoch microseconds) records the verdict without them: the fact never fails the check.</summary>
    private static async Task<CheckObserved> FreshnessObservedAsync(
        RunContext ctx, CheckNodeDef def, string relation, TimeSpan maxAge, bool passed, CancellationToken ct)
    {
        var observed = new CheckObserved
        {
            Metric = CheckObserved.MetricAgeSeconds, Unit = CheckObserved.UnitSeconds,
            Bound = new FactBound { Max = (long)maxAge.TotalSeconds }, Passed = passed,
        };
        try
        {
            var probe = await EventTimeProbe.RunAsync(ctx, def.PipelineName, def.Check.Columns[0], relation, ct)
                .ConfigureAwait(false);
            return observed with
            {
                Rows = probe.Rows,
                Value = probe.LatestUtc is { } latest
                    ? (long)Math.Floor((ctx.EffectiveTime.GetUtcNow().UtcDateTime - latest).TotalSeconds)
                    : null,
                Latest = probe.Latest,
                Withheld = probe.Withheld ? DataFactsJson.WithheldMarked : null,
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return observed;
        }
    }

    /// <summary>violations = count of ROWS whose column value is non-null and
    /// outside the list. NULLs pass deliberately (null-checking is not_null's
    /// job); the predicate spells `is not null and ... not in` out rather than leaning on SQL
    /// three-valued NOT IN semantics. Sample = up to 5 DISTINCT offending values, not whole rows —
    /// the useful answer for an enum check ("what unexpected values appeared?").</summary>
    private static async Task<NodeResult> RunAcceptedValuesAsync(
        DagNode node, RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var duck = ctx.Duck;
        var column = ArrowInterop.QuoteQualified(def.Check.Columns[0]);
        var predicate = AcceptedValuesPredicate(def);

        var (violations, total) = await CountsAsync(duck,
            $"select count(*) filter (where {predicate}), count(*) from {relation}", ct).ConfigureAwait(false);
        var observed = Zero(CheckObserved.MetricUnexpectedRows, CheckObserved.UnitRows, violations, total);
        if (violations == 0)
        {
            return Pass(node, observed);
        }

        if (!def.SampleValues)
        {
            return FailSuppressed(node, def, violations, observed);
        }

        var values = await ReferenceProjectionAsync(ctx, def, relation, ct).ConfigureAwait(false);
        if (values is null)
        {
            return FailSuppressed(node, def, violations, observed, SamplesWithheld);
        }

        var sample = await SampleAsync(duck,
            $"select distinct {values} from {relation} where {predicate} limit 5", ct).ConfigureAwait(false);
        return Fail(node, def, violations, sample, observed);
    }

    /// <summary>The user's SQL runs VERBATIM (no templating)
    /// against the staging DB and returns VIOLATING rows — violations = its row count,
    /// pass = zero rows. Trailing semicolons/whitespace are trimmed so the query wraps as a
    /// subquery. The check depends only on its owning pipeline; referencing other pipelines'
    /// tables is undefined ordering (documented). A malformed query surfaces DuckDB's own error on
    /// the check node.</summary>
    private static async Task<NodeResult> RunCustomSqlAsync(
        DagNode node, RunContext ctx, CheckNodeDef def, CancellationToken ct)
    {
        var duck = ctx.Duck;
        var sql = CustomSql(def);
        // Only the count query is published under --log-sql: the sample query is the same statement with limit 5.
        var countQuery = $"select count(*) from ({sql}) q";
        ctx.PublishNodeSql(node, countQuery);
        var violations = await duck.ScalarAsync<long>(countQuery, ct).ConfigureAwait(false);
        var observed = Zero(CheckObserved.MetricViolatingRows, CheckObserved.UnitRows, violations, null);
        if (violations == 0)
        {
            return Pass(node, observed);
        }

        if (!def.SampleValues)
        {
            return FailSuppressed(node, def, violations, observed);
        }

        // Its columns are whatever the SQL names them, so a withheld column could come back under any alias.
        if (ctx.CheckSamples is { WithholdsAnything: true })
        {
            return FailSuppressed(node, def, violations, observed, SamplesWithheld);
        }

        var sample = await SampleAsync(duck, $"select * from ({sql}) q limit 5", ct).ConfigureAwait(false);
        return Fail(node, def, violations, sample, observed);
    }

    /// <summary>YAML scalar -> typed DuckDB literal. Only loader-shaped scalars arrive here
    /// (PZ0113 refuses everything else at config time); strings use single-quote doubling, the
    /// codebase's literal injection-safety idiom.</summary>
    private static string FormatLiteral(object? value) => value switch
    {
        string s => ArrowInterop.QuoteLiteral(s),
        long l => l.ToString(CultureInfo.InvariantCulture),
        double d => d.ToString(CultureInfo.InvariantCulture),
        bool b => b ? "true" : "false",
        _ => throw new InvalidOperationException(
            $"accepted_values literal of type '{value?.GetType().ToString() ?? "null"}' survived loader validation."),
    };

    private static long? ParseBound(IReadOnlyDictionary<string, object?> options, string key) =>
        options.TryGetValue(key, out var value) && value is not null
            ? Convert.ToInt64(value, CultureInfo.InvariantCulture)
            : null;

    private static NodeResult UnknownType(DagNode node, string type)
    {
        var error = new PzError(PzErrorCode.CheckFailed,
            $"unknown check type '{type}'", null, null,
            "not_null | unique | row_count | freshness | accepted_values | custom_sql");
        return NodeResult.Failed(node, error);
    }

    private static NodeResult Pass(DagNode node, CheckObserved observed) =>
        new(node.Id, node.Kind, node.Name, NodeStatus.Success, 0, TimeSpan.Zero, null) { CheckObserved = observed };

    /// <summary>A count that must be zero: <c>bound.max = 0</c>, with the relation's rows when they mean anything.</summary>
    private static CheckObserved Zero(string metric, string unit, long value, long? rows) => new()
    {
        Metric = metric, Unit = unit, Value = value, Rows = rows, Bound = new FactBound { Max = 0 }, Passed = value == 0,
    };

    /// <summary>Two counts from one aggregate statement (a violation count and the relation's rows).</summary>
    private static async Task<(long First, long Second)> CountsAsync(IDuckSession duck, string sql, CancellationToken ct)
    {
        var rows = await PreviewSampler.QueryStringsAsync(duck,
            $"select cast(a as varchar), cast(b as varchar) from ({sql}) q(a, b)", ct).ConfigureAwait(false);
        return (long.Parse(rows[0][0]!, CultureInfo.InvariantCulture), long.Parse(rows[0][1]!, CultureInfo.InvariantCulture));
    }

    private static NodeResult Fail(DagNode node, CheckNodeDef def, long violations, string sample, CheckObserved observed)
    {
        var message = $"check {def.Check.Type} failed on staging.{def.PipelineName}: " +
            $"{violations} violation(s); sample: {sample}";
        var error = new PzError(PzErrorCode.CheckFailed, message, null, null, null);
        return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Failed, violations, TimeSpan.Zero, error)
        {
            CheckObserved = observed,
        };
    }

    /// <summary>The PII opt-out path -- violation COUNT still shown,
    /// no per-row VALUES. Since <see cref="NodeResult.Error"/> is the sole source both
    /// <c>RunResultsWriter</c> (run_results.json) and <c>RunEventPublisher</c> (the NDJSON event stream)
    /// read the failure message from, suppressing the sample here suppresses it from both.</summary>
    private static NodeResult FailSuppressed(DagNode node, CheckNodeDef def, long violations, CheckObserved observed,
        string reason = "samples disabled")
    {
        var message = $"check {def.Check.Type} failed on staging.{def.PipelineName}: " +
            $"{violations} violation(s) ({reason})";
        var error = new PzError(PzErrorCode.CheckFailed, message, null, null, null);
        return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Failed, violations, TimeSpan.Zero, error)
        {
            CheckObserved = observed,
        };
    }

    private const string SamplesWithheld = "samples withheld: the project withholds columns";

    private static string Hidden(string alias) => $"'{PreviewSampler.Redacted}' as {ArrowInterop.QuoteIdentifier(alias)}";

    /// <summary>Each column of the staging relation with its DuckDB type, in order, first of a name only.</summary>
    private static async Task<List<KeyValuePair<string, string>>> RelationColumnsAsync(
        IDuckSession duck, string relation, CancellationToken ct)
    {
        var rows = await PreviewSampler.QueryStringsAsync(duck,
            $"select column_name, column_type from (describe select * from {relation})", ct).ConfigureAwait(false);
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        return [.. rows.Where(r => seen.Add(r[0]!)).Select(r => new KeyValuePair<string, string>(r[0]!, r[1] ?? ""))];
    }

    private static Dictionary<string, string> ByName(List<KeyValuePair<string, string>> columns) =>
        new(columns, StringComparer.OrdinalIgnoreCase);

    /// <summary>Every column of the staging relation once, each under an explicit alias, any not shown (see
    /// <see cref="CheckSampleMask.WithholdsReference"/>) as a literal put in its place in DuckDB, so a withheld value
    /// never reaches this process. Null when a check reference
    /// resolves to no column, so nothing can be said about what it would show: the caller drops the sample.</summary>
    private static async Task<string?> RowProjectionAsync(RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var described = await RelationColumnsAsync(ctx.Duck, relation, ct).ConfigureAwait(false);
        var columns = ByName(described);
        if (ctx.CheckSamples is not { } mask)
        {
            return string.Join(", ", described.Select(c => $"{ArrowInterop.QuoteIdentifier(c.Key)} as {ArrowInterop.QuoteIdentifier(c.Key)}"));
        }

        // A column is shown when a check reference to it is shown. With nothing withheld anywhere every other column
        // is shown too; while anything is withheld, nothing else is.
        var shown = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var hidden = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var reference in def.Check.Columns)
        {
            var withheld = mask.WithholdsReference(def.PipelineName, reference, columns, out var root);
            if (root is null)
            {
                return null;
            }

            (withheld ? hidden : shown).Add(root);
        }

        return string.Join(", ", described.Select(c =>
            !hidden.Contains(c.Key) && (shown.Contains(c.Key) || (!mask.WithholdsAnything && !mask.Withholds(def.PipelineName, c.Key)))
                ? $"{ArrowInterop.QuoteIdentifier(c.Key)} as {ArrowInterop.QuoteIdentifier(c.Key)}"
                : Hidden(c.Key)));
    }

    /// <summary>The check's own column references, each once and under an explicit alias (the reference as written),
    /// a withheld one as a literal. Null when a reference resolves to no column of the staging relation.</summary>
    private static async Task<string?> ReferenceProjectionAsync(RunContext ctx, CheckNodeDef def, string relation, CancellationToken ct)
    {
        var references = def.Check.Columns.Distinct(StringComparer.OrdinalIgnoreCase).ToList();
        if (ctx.CheckSamples is not { } mask)
        {
            return string.Join(", ", references.Select(r => $"{ArrowInterop.QuoteQualified(r)} as {ArrowInterop.QuoteIdentifier(r)}"));
        }

        var columns = ByName(await RelationColumnsAsync(ctx.Duck, relation, ct).ConfigureAwait(false));
        var parts = new List<string>(references.Count);
        foreach (var reference in references)
        {
            if (mask.WithholdsReference(def.PipelineName, reference, columns, out var root))
            {
                if (root is null)
                {
                    return null;
                }

                parts.Add(Hidden(reference));
            }
            else
            {
                parts.Add($"{ArrowInterop.QuoteQualified(reference)} as {ArrowInterop.QuoteIdentifier(reference)}");
            }
        }

        return string.Join(", ", parts);
    }

    /// <summary>Reads only the FIRST Arrow batch of <paramref name="sql"/> (a `limit 5` query never
    /// produces more than one batch in practice, but this only ever looks at the first regardless)
    /// and formats its rows as <c>{col=value, ...}</c> joined with <c>; </c>.</summary>
    private static async Task<string> SampleAsync(IDuckSession duck, string sql, CancellationToken ct)
    {
        try
        {
            return await FirstBatchAsync(duck, sql, ct).ConfigureAwait(false);
        }
        catch (NotSupportedException)
        {
            // A column the Arrow path does not carry (VARIANT, SMALLINT…), or a nested one the sample formatter
            // does not render, must not turn a failed check into an engine failure: sample the same rows with
            // every cell as DuckDB's text.
            return await FirstBatchAsync(duck, $"select cast(columns(*) as varchar) from ({sql}) q", ct)
                .ConfigureAwait(false);
        }
    }

    private static async Task<string> FirstBatchAsync(IDuckSession duck, string sql, CancellationToken ct)
    {
        await foreach (var batch in duck.QueryArrowAsync(sql, ct: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                return FormatBatch(batch);
            }
        }

        return string.Empty;
    }

    private static string FormatBatch(RecordBatch batch)
    {
        var fields = batch.Schema.FieldsList;
        var rows = new List<string>(batch.Length);
        for (var r = 0; r < batch.Length; r++)
        {
            var cells = new List<string>(fields.Count);
            for (var c = 0; c < fields.Count; c++)
            {
                cells.Add($"{fields[c].Name}={FormatValue(batch.Column(c), r)}");
            }

            rows.Add("{" + string.Join(", ", cells) + "}");
        }

        return string.Join("; ", rows);
    }

    /// <summary>Same v0 type matrix <c>ArrowInterop.ToDuckDbType</c>/<c>NormalizeNativeArrowSchema</c>
    /// already commit to elsewhere in the engine; an unmapped array type throws NotSupportedException
    /// naming it, rather than silently rendering something misleading.</summary>
    private static string FormatValue(IArrowArray array, int index)
    {
        if (array.IsNull(index))
        {
            return "null";
        }

        return array switch
        {
            Int32Array a => a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture),
            DoubleArray a => a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture),
            Decimal128Array a => Decimal128Cells.GetExactString(a, index),
            StringArray a => a.GetString(index),
            BooleanArray a => a.GetValue(index)!.Value.ToString(CultureInfo.InvariantCulture),
            Date32Array a => a.GetDateOnly(index)!.Value.ToString("O", CultureInfo.InvariantCulture),
            TimestampArray a => a.GetTimestamp(index)!.Value.ToString("O", CultureInfo.InvariantCulture),
            _ => throw new NotSupportedException(
                $"Arrow array type '{array.GetType()}' has no sample formatter in the v0 type matrix."),
        };
    }
}
