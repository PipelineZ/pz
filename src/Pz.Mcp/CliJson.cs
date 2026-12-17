using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Engine.Planning;
using Pz.Mcp.Handlers;

namespace Pz.Mcp;

/// <summary>The envelopes `pz --json` writes for the verbs that have an MCP counterpart. Each method
/// calls the very writer the matching MCP tool uses, so the CLI and the tool cannot drift: one writer per
/// shape. Unlike the MCP handlers, these take already-loaded objects and do no path guarding or hint
/// rewriting: the plain CLI trusts its paths and keeps its CLI hints. Notices and warnings that text mode
/// prints ride inside the envelope (<c>notices</c>, <c>warnings</c>) so stdout holds exactly one line.</summary>
public static class CliJson
{
    /// <summary>`pz compile --json`: the pz_compile envelope.</summary>
    public static string Compile(
        IReadOnlyList<DagNode> nodes, IReadOnlyList<string> notices, IReadOnlyList<PzWarning> warnings) =>
        VerifyTools.CompileEnvelope(nodes, notices, warnings);

    /// <summary>`pz ls --json`: {nodes:[{id,name,kind,dependsOn,tags,file?}]} in the given (topological)
    /// order, plus notices/warnings.</summary>
    public static string Ls(
        IReadOnlyList<DagNode> nodes, IReadOnlyList<string> notices, IReadOnlyList<PzWarning> warnings) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            EnvelopeJson.WriteDagNodes(json, nodes, listing: true);
            EnvelopeJson.WriteStringArray(json, "notices", notices);
            EnvelopeJson.WriteWarnings(json, warnings);
            json.WriteEndObject();
        });

    /// <summary>`pz validate --json`: the pz_validate envelope plus notices/warnings.</summary>
    public static string Validate(
        int pipelines, int connectionsChecked, IReadOnlyList<string> undeclaredDatasets,
        IReadOnlyList<string> notices, IReadOnlyList<PzWarning> warnings) =>
        VerifyTools.ValidateEnvelope(pipelines, connectionsChecked, undeclaredDatasets, notices, warnings);

    /// <summary>`pz plan --json`: the pz_plan envelope plus notices/warnings.</summary>
    public static string Plan(
        IReadOnlyList<PlannedNode> nodes, ExecutionPlan plan,
        IReadOnlyList<string> notices, IReadOnlyList<PzWarning> warnings) =>
        VerifyTools.PlanEnvelope(nodes, plan.MemoryBudget.TotalBytes, notices, warnings);

    /// <summary>`pz state show --json`: the pz_state envelope. A non-null <paramref name="key"/> keeps
    /// only the entries stored under that key.</summary>
    public static string State(McpStateStores stores, string? key, out bool corrupt) =>
        IntrospectTools.StateEnvelope(stores, key, out corrupt);

    /// <summary>The failure envelope (<c>ok:false</c>, <c>errors[]</c>).</summary>
    public static string Errors(IReadOnlyList<PzError> errors) => ToolEnvelope.Errors(errors);
}
