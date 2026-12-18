using System.Text.Json;
using Pz.Host;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Engine.Planning;

namespace Pz.Mcp.Handlers;

/// <summary>pz_compile / pz_validate / pz_plan — the read-only verify tools. Every handler is
/// console-free (notices/warnings/results ride the returned envelope, never Console.*) and follows
/// the same shape: try the phase composition, catch <see cref="PzValidationException"/>, turn it into
/// <see cref="ToolEnvelope.Errors"/>. Result payloads never carry SQL text or connection config values
/// (secret/SQL hygiene) — node names/kinds/ids only, and planner Reason strings, which are
/// template-only by the same binding convention plan.json itself relies on.
///
/// These tools are read-only and deliberately never write to <c>.pz/target</c> — no
/// <c>manifest.json</c> (compile), no <c>plan.json</c> (plan), no <c>schemas.json</c> (validate
/// --connect's schema-drift cache). Each handler runs the same in-memory validation work its CLI
/// verb counterpart does, but stops short of that verb's own artifact-writing step; a caller that
/// wants an artifact written (e.g. the schema cache warmed for later drift detection) runs the
/// actual `pz` CLI verb, not this tool. Doc comments below describing a handler's tiers/phases as
/// mirroring its CLI verb mean the validation logic, not the verb's console output or file
/// writes.</summary>
internal static class VerifyTools
{
    /// <summary>pz_compile: render pipelines, build the DAG. Result: {nodes:[{id,name,kind,dependsOn}],
    /// notices:[…], warnings:[…]}.</summary>
    internal static Task<string> CompileAsync(string projectDir, PzHost pz, CancellationToken ct)
    {
        try
        {
            var session = ProjectPhases.Open(pz, projectDir);
            var (compiled, notices) = ProjectPhases.Compile(session, anchor: false);
            return Task.FromResult(CompileEnvelope(compiled.Dag.Nodes, notices, compiled.Dag.Warnings));
        }
        catch (PzValidationException ex)
        {
            return Task.FromResult(ToolEnvelope.Errors(ex.Errors));
        }
    }

    /// <summary>The pz_compile envelope; also what `pz compile --json` writes (one writer per shape).</summary>
    internal static string CompileEnvelope(
        IReadOnlyList<DagNode> nodes, IReadOnlyList<string> notices, IReadOnlyList<PzWarning> warnings) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            EnvelopeJson.WriteDagNodes(json, nodes);
            EnvelopeJson.WriteStringArray(json, "notices", notices);
            EnvelopeJson.WriteWarnings(json, warnings);
            json.WriteEndObject();
        });

    /// <summary>The pz_validate success envelope; also what `pz validate --json` writes. The CLI passes
    /// <paramref name="extras"/> (notices, warnings) so nothing it would print rides outside the
    /// envelope; pz_validate passes none and its bytes are unchanged.</summary>
    internal static string ValidateEnvelope(
        int pipelines, int connectionsChecked, IReadOnlyList<string> undeclaredDatasets,
        IReadOnlyList<string>? notices = null, IReadOnlyList<PzWarning>? warnings = null) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            json.WriteNumber("pipelines", pipelines);
            json.WriteNumber("connections_checked", connectionsChecked);
            EnvelopeJson.WriteStringArray(json, "undeclared_datasets", undeclaredDatasets);
            if (notices is not null) { EnvelopeJson.WriteStringArray(json, "notices", notices); }
            if (warnings is not null) { EnvelopeJson.WriteWarnings(json, warnings); }
            json.WriteEndObject();
        });

    /// <summary>The pz_plan envelope; also what `pz plan --json` writes (with notices/warnings added).</summary>
    internal static string PlanEnvelope(
        IReadOnlyList<PlannedNode> nodes, long memoryBudgetBytes,
        IReadOnlyList<string>? notices = null, IReadOnlyList<PzWarning>? warnings = null, PlanReport? report = null) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            json.WriteStartArray("nodes");
            foreach (var node in nodes)
            {
                json.WriteStartObject();
                json.WriteString("node", node.Name);
                json.WriteString("strategy", StrategyName(node.Strategy));
                json.WriteString("reason", node.Reason);
                if (node.Pushdown is { } pushdown)
                {
                    json.WriteStartObject("pushdown");
                    if (pushdown.ColumnsPushed is { } columns)
                    {
                        json.WriteNumber("columns_pushed", columns);
                    }

                    json.WriteBoolean("predicate_pushed", pushdown.PredicatePushed);
                    json.WriteEndObject();
                }

                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteNumber("memory_budget_bytes", memoryBudgetBytes);
            if (report is not null)
            {
                WriteEffects(json, report);
            }

            if (notices is not null) { EnvelopeJson.WriteStringArray(json, "notices", notices); }
            if (warnings is not null) { EnvelopeJson.WriteWarnings(json, warnings); }
            json.WriteEndObject();
        });

    /// <summary>The effects a plan would have and the hash an approval names (<c>effects_hash</c>), and, only for a
    /// project with a policy.yml, what the policy says about running it as this actor (<c>policy</c>).</summary>
    private static void WriteEffects(System.Text.Json.Utf8JsonWriter json, PlanReport report)
    {
        json.WriteStartArray("effects");
        foreach (var item in report.Effects)
        {
            json.WriteStartObject();
            json.WriteString("kind", item.Kind);
            json.WriteString("node_id", item.NodeId);
            json.WriteString("target", item.Target);
            if (item.Strategy is { } strategy) { json.WriteString("strategy", strategy); }
            if (item.MergeKeys is { } keys) { EnvelopeJson.WriteStringArray(json, "merge_keys", keys); }
            if (item.Duplicates is { } duplicates) { json.WriteString("duplicates", duplicates); }
            json.WriteEndObject();
        }

        json.WriteEndArray();
        json.WriteString("effects_hash", report.EffectsHash);
        if (report.PolicyDecisions.Count > 0)
        {
            json.WriteStartArray("policy");
            foreach (var decision in report.PolicyDecisions)
            {
                json.WriteStartObject();
                json.WriteString("verdict", decision.Verdict == Pz.Host.Policy.Verdict.Deny ? "deny" : "needs_approval");
                json.WriteString("code", decision.Code);
                json.WriteString("subject", decision.Subject);
                json.WriteString("rule", decision.Rule);
                json.WriteString("next_step", decision.Next);
                json.WriteEndObject();
            }

            json.WriteEndArray();
        }
    }

    /// <summary>pz_validate: tiers 1-4 always, tier 5 (live connectivity + schema drift) only when
    /// <paramref name="connect"/> is true — tiers run cheapest-first exactly like `pz validate`, so a
    /// broken project never reaches a network probe. Result on success:
    /// {pipelines: N, connections_checked: N, undeclared_datasets:[…]}.
    ///
    /// Unlike `pz validate --connect`, tier 5 here never writes the schema cache — no
    /// <c>.pz/target/schemas.json</c> (class doc: read-only). A caller that wants the schema-drift cache
    /// warmed runs `pz validate --connect` itself.</summary>
    internal static async Task<string> ValidateAsync(
        string projectDir, bool connect, PzHost pz, CancellationToken ct)
    {
        try
        {
            await using var session = ProjectPhases.Open(pz, projectDir);
            // Compiled here, with the DAG path guard, so the session's validate reuses this exact compile.
            ProjectPhases.Compile(session, anchor: false);
            var result = await session.ValidateAsync(new ValidateOptions(connect), ct).ConfigureAwait(false);
            if (!result.Ok)
            {
                return ToolEnvelope.Errors(result.Errors);
            }

            var report = result.Value!;
            return ValidateEnvelope(report.Pipelines, report.ConnectionsChecked, report.UndeclaredDatasets);
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
    }

    /// <summary>pz_plan: the per-node execution strategy the engine would use (native scan/copy vs.
    /// the universal batch path) — Check nodes excluded, exactly like `pz plan`'s console table.
    /// Result: {nodes:[{node,strategy,reason,pushdown?}], memory_budget_bytes}.</summary>
    internal static async Task<string> PlanAsync(
        string projectDir, PzHost pz, CancellationToken ct, bool fullRefresh = false)
    {
        try
        {
            await using var session = ProjectPhases.Open(pz, projectDir);
            // Anchored before compiling, as `pz plan` does: every node carries its connection's config, so
            // the anchor must be in the DAG for a relative path to resolve against the project when the planner
            // opens the connector.
            ProjectPhases.Compile(session, anchor: true);
            var result = await session.PlanAsync(new PlanOptions(FullRefresh: fullRefresh), ct).ConfigureAwait(false);
            if (!result.Ok)
            {
                return ToolEnvelope.Errors(result.Errors);
            }

            return PlanEnvelope(
                result.Value!.Plan.Nodes, result.Value.Plan.MemoryBudget.TotalBytes, report: result.Value);
        }
        catch (PzValidationException ex)
        {
            return ToolEnvelope.Errors(ex.Errors);
        }
    }

    // Mirrors PlanWriter.StrategyName (internal to Pz.Engine, not visible across assemblies) so the
    // MCP result uses the exact same strategy names as plan.json and `pz plan`'s console table.
    private static string StrategyName(EdgeStrategy strategy) => strategy switch
    {
        EdgeStrategy.NativeScan => "native_scan",
        EdgeStrategy.NativeCopy => "native_copy",
        EdgeStrategy.Spool => "spool",
        EdgeStrategy.ArrowStream => "arrow_stream",
        EdgeStrategy.DuckSql => "duck_sql",
        _ => throw new ArgumentOutOfRangeException(nameof(strategy), strategy, "unknown strategy"),
    };
}
