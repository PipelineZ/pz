using Pz.Host;
using Pz.Contracts;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Pz.Core.Validation;
using Pz.Engine.Preview;
using Pz.Engine.Staging;

namespace Pz.Mcp.Handlers;

/// <summary>pz_preview / pz_staging_query -- the data-reading tools, registered ONLY under
/// <c>--allow-data</c> (<see cref="PzMcpServer"/>): unlike every other tool, their result carries rows of the
/// project's data, which enter the agent's context and its model provider. A capability separate from
/// <c>--allow-run</c>: a run puts no rows in context, and an operator may let an agent author without letting it
/// see production data.
///
/// Both do what the CLI verbs do, over the same Pz.Engine code (<see cref="PreviewRunReader"/>,
/// <see cref="StagingQueryRunner"/>, and <see cref="PzHost.PreviewFreshAsync"/> for the fresh path), with the
/// same bounds and the same redaction. Cells are written by <see cref="PreviewJson"/>, the writer the CLI
/// uses. A refusal is an envelope <c>errors</c> entry with its <c>next_step</c>, never a hint folded into the
/// message.
///
/// A run is named by <c>run_id</c>, a plain directory name under <c>.pz/runs</c>; omitted, the latest run the
/// state store knows is used.</summary>
internal static partial class DataTools
{
    /// <summary>The row count `pz staging query` defaults to.</summary>
    private const int DefaultStagingLimit = 50;

    [GeneratedRegex("^[A-Za-z0-9._-]+$")]
    private static partial Regex PlainRunId();

    /// <summary>The policy of the agent asking: this server is always the agent actor. A malformed policy.yml is a
    /// refusal, never an allow-all.</summary>
    private static Pz.Host.Policy.PolicyScope AgentPolicy(string projectDir, PzHost pz)
    {
        var resolved = pz.ResolvePolicy(projectDir, null, Pz.Core.Policy.PolicyActor.Agent);
        return resolved.Value ?? throw new PzValidationException(Pz.Host.DiagnosticMapper.ToErrors(resolved.Errors));
    }

    internal static async Task<string> PreviewAsync(
        string projectDir, string node, string? runId, bool fresh, int? limit, int? slice, string? varsJson,
        PzHost pz, CancellationToken ct)
    {
        var effectiveLimit = limit ?? PreviewLimits.DefaultLimit;
        if (ValidatePreview(runId, fresh, effectiveLimit, slice, varsJson) is { Count: > 0 } invalid)
        {
            return ToolEnvelope.Errors(invalid);
        }

        try
        {
            PreviewResult result;
            if (fresh)
            {
                // The fresh path loads the project inside the host, which never routes through ProjectPhases:
                // the path-escape guard has to run here, before anything computes.
                // The guard runs on the configuration that will execute: this project with the caller's vars.
                ProjectPhases.LoadAndCompile(projectDir, anchor: false, varsJson);
                var outcome = await pz.PreviewFreshAsync(
                    new PreviewFreshRequest(projectDir, node, effectiveLimit, slice ?? PreviewLimits.DefaultSlice, varsJson,
                        OnMessage: ProjectPhases.EmitAdvisory) { Actor = ActorKind.Ai, Policy = AgentPolicy(projectDir, pz) },
                    ct).ConfigureAwait(false);
                if (outcome.Value is not { } sample)
                {
                    return ToolEnvelope.Errors(outcome.Errors);
                }

                result = sample;
            }
            else
            {
                var id = ResolveRunId(projectDir, runId, pz, "pz_preview");
                // Masked by the project's marks as it compiles now too; when it does not compile they are unknown.
                if (CompiledMarks(pz, projectDir).Marks is not { } current)
                {
                    return ToolEnvelope.Errors([MarksUnknown("pz_preview")]);
                }

                var read = await pz.PreviewRunAsync(
                        RunDir(projectDir, id), id, node, effectiveLimit, ActorKind.Ai, ct, AgentPolicy(projectDir, pz), current)
                    .ConfigureAwait(false);
                if (read.Value is not { } rows)
                {
                    return ToolEnvelope.Errors(read.Errors);
                }

                result = rows;
            }

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                json.WriteString("node", result.Node);
                json.WriteString("mode", result.Mode);
                WriteNullableString(json, "run_id", result.RunId);
                json.WriteStartArray("columns");
                foreach (var column in result.Columns)
                {
                    json.WriteStartObject();
                    json.WriteString("name", column.Name);
                    json.WriteString("type", column.Type);
                    json.WriteBoolean("redacted", column.Redacted);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                PreviewJson.WriteRows(json, result.Rows);
                if (result.TotalRows is { } total)
                {
                    json.WriteNumber("total_rows", total);
                }
                else
                {
                    json.WriteNull("total_rows");
                }

                json.WriteNumber("limit", result.Limit);
                json.WriteBoolean("sliced", result.Sliced);
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    internal static async Task<string> StagingQueryAsync(
        string projectDir, string sql, string? runId, int? limit, PzHost pz, CancellationToken ct)
    {
        var effectiveLimit = limit ?? DefaultStagingLimit;
        var invalid = new List<PzError>();
        if (string.IsNullOrWhiteSpace(sql) || StagingQueryRunner.Normalize(sql).Length == 0)
        {
            invalid.Add(StagingOptions("sql takes one SELECT over the run's tables"));
        }

        if (effectiveLimit is < 1 or > StagingQueryRunner.MaxLimit)
        {
            invalid.Add(StagingOptions(
                $"limit must be 1-{StagingQueryRunner.MaxLimit} (got {effectiveLimit.ToString(CultureInfo.InvariantCulture)})"));
        }

        if (runId is not null && !IsPlainRunId(runId))
        {
            invalid.Add(StagingOptions($"run_id takes a run id, a plain directory name under .pz/runs (got '{runId}')"));
        }

        if (invalid.Count > 0)
        {
            return ToolEnvelope.Errors(invalid);
        }

        try
        {
            var id = ResolveRunId(projectDir, runId, pz, "pz_staging_query");
            // Before any SQL runs: a query cannot honour marks, so it is refused while the project marks any column
            // anywhere (ephemeral pipelines and entities included, which the run's index does not know), or cannot say.
            if (CompiledMarks(pz, projectDir).Marks is not { Count: 0 })
            {
                return ToolEnvelope.Errors([MarksUnknown("pz_staging_query")]);
            }


            // The refusal of a run with redacted columns is this server's policy, not the host's: a query cannot
            // honour marks, and an agent must never see a column the operator marked.
            var policy = AgentPolicy(projectDir, pz);
            var queried = await pz.QueryStagingAsync(
                    RunDir(projectDir, id), id, sql, effectiveLimit, refuseRedactedRuns: true, ActorKind.Ai, ct, policy)
                .ConfigureAwait(false);
            if (queried.Value is not { } result)
            {
                return ToolEnvelope.Errors(queried.Errors);
            }

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                WriteNullableString(json, "run_id", result.RunId);
                json.WriteStartArray("columns");
                foreach (var column in result.Columns)
                {
                    json.WriteStartObject();
                    json.WriteString("name", column.Name);
                    json.WriteString("type", column.Type);
                    json.WriteEndObject();
                }

                json.WriteEndArray();
                PreviewJson.WriteRows(json, result.Rows);
                json.WriteNumber("limit", result.Limit);
                json.WriteBoolean("truncated", result.Truncated);
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    /// <summary>pz_profile: one node's recorded data profile (counts, null counts, and for a <c>profile: full</c> node
    /// min/max/distinct/median/frequent values), read from the run's results with no DuckDB. Under
    /// <c>--allow-data</c> because min, max and frequent values are cell values; a column marked <c>redact: true</c>
    /// has none, and a run in which any profile withheld a column is answered counts-only (every cell value removed).</summary>
    internal static async Task<string> ProfileAsync(
        string projectDir, string node, string? runId, string? column, int? history, PzHost pz, CancellationToken ct)
    {
        if (runId is not null && !IsPlainRunId(runId))
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.ProfileUnavailable,
                $"pz_profile: run_id takes a run id, a plain directory name under .pz/runs (got '{runId}').", null, null,
                "omit run_id for the latest run")]);
        }

        if (history is < 0 or > 50)
        {
            return ToolEnvelope.Errors([new PzError(PzErrorCode.ProfileUnavailable,
                "pz_profile: history must be 0-50.", null, null, "omit history, or pass how many earlier runs to list")]);
        }

        try
        {
            var project = ProjectPhases.Load(projectDir);
            var store = pz.OpenReadyState(project, projectDir).Artifacts;
            // An AI actor is shown no cell value of a pii column (any node's: the safe side) or a hidden one. pii can be
            // declared at a source() call site, which only the compiled DAG carries; a project that does not compile
            // right now shows counts only.
            var (pii, currentNodes) = CompiledMarks(pz, projectDir);
            var report = await pz.ReadProfileAsync(store,
                ProfileQuery.For(runId ?? "latest", node, column, history ?? 0, Pz.Engine.Preview.ActorKind.Ai,
                    AgentPolicy(projectDir, pz), pii, currentNodes), ct)
                .ConfigureAwait(false);
            if (report.Value is not { } value)
            {
                return ToolEnvelope.Errors(report.Errors);
            }

            return ToolEnvelope.Ok(json =>
            {
                json.WriteStartObject("result");
                ProfileReportJson.WriteFields(json, value);
                json.WriteEndObject();
            });
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
        catch (PzConfigException ex)
        {
            return ToolEnvelope.Errors([ex.Error]);
        }
    }

    /// <summary>The option rules `pz preview` applies, every break aggregated as PZ0539 naming the rule.</summary>
    private static List<PzError> ValidatePreview(string? runId, bool fresh, int limit, int? slice, string? varsJson)
    {
        var errors = new List<PzError>();
        if (fresh && runId is not null)
        {
            errors.Add(PreviewOptions("give run_id or fresh=true, not both"));
        }

        if (limit is < 1 or > PreviewLimits.MaxLimit)
        {
            errors.Add(PreviewOptions(
                $"limit must be 1-{PreviewLimits.MaxLimit} (got {limit.ToString(CultureInfo.InvariantCulture)})"));
        }

        if (slice is { } s)
        {
            if (!fresh)
            {
                errors.Add(PreviewOptions("slice applies only with fresh=true"));
            }
            else if (s is < 1 or > PreviewLimits.MaxSlice)
            {
                errors.Add(PreviewOptions(
                    $"slice must be 1-{PreviewLimits.MaxSlice} (got {s.ToString(CultureInfo.InvariantCulture)})"));
            }
        }

        if (varsJson is not null && !fresh)
        {
            errors.Add(PreviewOptions("vars applies only with fresh=true; a run's values are already in its staging"));
        }

        if (runId is not null && !IsPlainRunId(runId))
        {
            errors.Add(PreviewOptions($"run_id takes a run id, a plain directory name under .pz/runs (got '{runId}')"));
        }

        return errors;
    }

    private static bool IsPlainRunId(string runId) => PlainRunId().IsMatch(runId) && runId is not ("." or "..");

    /// <summary>The run to read: the one named, else the latest the state store knows. A project that has never
    /// run has none, which is PZ0502 with the way to make one.</summary>
    private static string ResolveRunId(string projectDir, string? runId, PzHost pz, string tool)
    {
        if (runId is not null)
        {
            return runId;
        }

        var project = ProjectPhases.Load(projectDir);
        var latest = pz.OpenReadyState(project, projectDir).Artifacts.ReadLatest();
        return latest?.RunId ?? throw new PzValidationException([new PzError(PzErrorCode.NoPriorRun,
            $"{tool}: this project has no run to read.", null, null,
            tool == "pz_preview"
                ? "pass fresh=true to compute the node now, or run the project first (pz_run needs --allow-run)"
                : "run the project first (pz_run needs --allow-run, or `pz run` in a shell), then query its staging")]);
    }

    private static string RunDir(string projectDir, string runId) => Path.Combine(projectDir, ".pz", "runs", runId);

    private static void WriteNullableString(Utf8JsonWriter json, string name, string? value)
    {
        if (value is null)
        {
            json.WriteNull(name);
        }
        else
        {
            json.WriteString(name, value);
        }
    }

    private static PzError PreviewOptions(string rule) =>
        new(PzErrorCode.PreviewOptionsInvalid, $"pz_preview: {rule}.", null, null,
            "fix the argument the message names; `pz_preview` reads a finished run (run_id, default the latest) or, with fresh=true, computes the node now");

    private static PzError MarksUnknown(string tool) => tool == "pz_preview"
        ? new(PzErrorCode.PreviewUnavailable, "pz_preview: the project does not compile now, so which columns are marked " +
            "redact or pii cannot be settled.", null, null, "fix the project so it compiles, then preview again")
        : new(PzErrorCode.McpStagingQueryRedacted, $"{tool}: the project marks columns redact or pii (on any node, " +
            "ephemeral pipelines and entities included), or does not compile now: a query cannot mask them.", null, null,
            "use pz_preview, which masks marked columns");

    private static PzError StagingOptions(string rule) =>
        new(PzErrorCode.StagingQueryOptionsInvalid, $"pz_staging_query: {rule}.", null, null,
            "pass one SELECT over the run's tables, named staging.<name>; `select * from duckdb_tables()` lists them");

    /// <summary>Whether the agent may read a recorded value derived from a cell (a freshness check's age and newest
    /// value, a sink's data as of): only while the project compiles now, marks no column and its policy hides none for
    /// the agent. Otherwise counts only, the <c>pz_profile</c> rule.</summary>
    internal static bool AgentSeesCellValues(PzHost pz, string projectDir)
    {
        if (CompiledMarks(pz, projectDir).Marks is not { Count: 0 })
        {
            return false;
        }

        try
        {
            return AgentPolicy(projectDir, pz).Rules is not { HideColumns.Count: > 0 };
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return false;
        }
    }

    /// <summary>Every column any compiled node marks redacted or pii, and every node's name and label, or nulls when the
    /// project does not compile.</summary>
    private static (List<string>? Marks, List<string>? Nodes) CompiledMarks(PzHost pz, string projectDir)
    {
        try
        {
            // Not disposed, as PolicyTools does not: under `pz serve` the session belongs to the cache.
            var session = ProjectPhases.Open(pz, projectDir);
            var (compiled, _) = ProjectPhases.Compile(session, anchor: false);
            return (
                [.. Pz.Engine.Preview.ProjectMarks.Of(compiled.Project, compiled.Dag).All],
                [.. compiled.Dag.Nodes.SelectMany(n => n.Label is { } label ? new[] { n.Name, label } : [n.Name])]);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            return (null, null);
        }
    }
}
