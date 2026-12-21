using System.Reflection;

namespace Pz.Contracts;

/// <summary>The JSON Schemas (draft 2020-12) of the wire shapes, embedded so a consumer reads them with no source
/// tree. Names: <c>run_results</c>, <c>manifest</c>, <c>run_event</c>, <c>connector_listing</c>, <c>envelope</c>, <c>change_report</c>,
/// <c>diagnostic</c>, <c>lineage</c>, <c>effects</c>, <c>run_metadata</c>; and, for editors, the YAML a project is
/// written in: <c>project</c>, <c>connections</c>, <c>pipeline_config</c> (pipelines/configs/*.yml) and <c>policy</c>. Each <c>$id</c> is <c>https://pipelinez.dev/schemas/&lt;name&gt;/v1.json</c>; the
/// version changes only on a breaking change, and shapes are otherwise append-only.</summary>
public static class ContractSchemas
{
    public static IReadOnlyList<string> Names { get; } =
        ["change_report", "connections", "connector_listing", "diagnostic", "effects", "envelope", "lineage", "manifest", "pipeline_config", "policy", "project", "run_event", "run_metadata", "run_results"];

    /// <summary>The schema document's text. Throws <see cref="ArgumentException"/> for an unknown name.</summary>
    public static string Get(string name)
    {
        using var stream = typeof(ContractSchemas).Assembly
            .GetManifestResourceStream($"Pz.Contracts.schemas.{name}.schema.json")
            ?? throw new ArgumentException($"no contract schema named '{name}'", nameof(name));
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
