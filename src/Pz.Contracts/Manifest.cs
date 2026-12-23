using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Pz.Contracts;

/// <summary>The compiled shape of a project: what <c>.pz/target/manifest.json</c> holds and what
/// <c>PzHost.Analyze</c> returns. Reading today's file populates <see cref="Project"/>, <see cref="Version"/>,
/// <see cref="GeneratedBy"/> and each node's id, kind, name, <see cref="ManifestNode.DependsOn"/>,
/// <see cref="ManifestNode.Tags"/> and <see cref="ManifestNode.File"/>; the remaining members are filled by
/// analysis only and are null or empty in a file.</summary>
public sealed record Manifest
{
    [JsonPropertyName("project")] public string Project { get; init; } = "";
    [JsonPropertyName("version")] public string? Version { get; init; }
    [JsonPropertyName("generatedBy")] public string? GeneratedBy { get; init; }
    [JsonPropertyName("nodes")] public IReadOnlyList<ManifestNode> Nodes { get; init; } = [];
    /// <summary>Every connection the project declares, with its location settings. Analysis only.</summary>
    [JsonPropertyName("connections")] public IReadOnlyList<ManifestConnection>? Connections { get; init; }
    /// <summary>Compile notices, in the order the compiler produced them. Analysis only.</summary>
    [JsonPropertyName("notices")] public IReadOnlyList<string>? Notices { get; init; }
    /// <summary>The environment-variable names the project asked for while analysed under a permissive
    /// environment, sorted ordinally. Analysis only.</summary>
    [JsonPropertyName("referencedVariables")] public IReadOnlyList<string>? ReferencedVariables { get; init; }
    /// <summary>The non-builtin connector packages <c>project.yml</c> declares under <c>connectors:</c>, in
    /// declaration order. Analysis only.</summary>
    [JsonPropertyName("connectors")] public IReadOnlyList<ManifestConnector>? Connectors { get; init; }
    /// <summary>Whether <c>pz.lock.json</c> sits next to <c>project.yml</c>; a stat, never a read. Analysis only.</summary>
    [JsonPropertyName("lockFile")] public ManifestLockFile? LockFile { get; init; }
    /// <summary>Every dataset read in change-data-capture mode, ordered by connection then entity. Analysis only.</summary>
    [JsonPropertyName("cdcDatasets")] public IReadOnlyList<ManifestCdcDataset>? CdcDatasets { get; init; }
    /// <summary>project.yml's <c>docs:</c> block, set when the project declares one. Analysis only.</summary>
    [JsonPropertyName("docs")] public ManifestDocs? Docs { get; init; }
    /// <summary>Every var project.yml declares, in file order, for a form that sets <c>--vars</c>. Analysis only.</summary>
    [JsonPropertyName("vars")] public IReadOnlyList<ManifestVar>? Vars { get; init; }
}

/// <summary>One var of project.yml. <see cref="Type"/> is set for a typed var (string, integer, number, boolean or
/// date) and absent for a plain one. <see cref="Default"/> is the declared value and <see cref="Options"/>, when
/// present, the only values the var accepts. <see cref="Withheld"/> is true, and default, description and options are
/// absent, for a var whose declaration reads the environment (its values are this machine's and may be secrets) or
/// whose name looks like a credential.</summary>
public sealed record ManifestVar
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("type")] public string? Type { get; init; }
    [JsonPropertyName("default")] public JsonNode? Default { get; init; }
    [JsonPropertyName("description")] public string? Description { get; init; }
    [JsonPropertyName("options")] public IReadOnlyList<JsonNode?>? Options { get; init; }
    [JsonPropertyName("withheld")] public bool Withheld { get; init; }
}

/// <summary>The project's <c>docs:</c> block: the catalog <see cref="Title"/> and the project-relative markdown file
/// (<see cref="Intro"/>) that opens the index.</summary>
public sealed record ManifestDocs
{
    [JsonPropertyName("title")] public string? Title { get; init; }
    [JsonPropertyName("intro")] public string? Intro { get; init; }
}

/// <summary>A declared connector package: <see cref="Id"/> is the NuGet package id.</summary>
public sealed record ManifestConnector
{
    [JsonPropertyName("id")] public string Id { get; init; } = "";
    [JsonPropertyName("version")] public string Version { get; init; } = "";
}

/// <summary><see cref="Path"/> is where <c>pz.lock.json</c> is looked for, relative to the project directory.</summary>
public sealed record ManifestLockFile
{
    [JsonPropertyName("present")] public bool Present { get; init; }
    [JsonPropertyName("path")] public string Path { get; init; } = "";
}

/// <summary>An entity read with <c>sync_mode: cdc</c>. <see cref="NodeId"/> is the source-load node that reads it.</summary>
public sealed record ManifestCdcDataset
{
    [JsonPropertyName("connection")] public string Connection { get; init; } = "";
    [JsonPropertyName("entity")] public string Entity { get; init; } = "";
    [JsonPropertyName("connector")] public string Connector { get; init; } = "";
    [JsonPropertyName("slot")] public string? Slot { get; init; }
    [JsonPropertyName("nodeId")] public string? NodeId { get; init; }
}

/// <summary>A column: a declared contract column, or a bound pipeline output column. <see cref="Type"/> is the
/// contract or DuckDB type name; empty for a column that is only documented. <see cref="Nullable"/> is set only when
/// it is known (a contract column declared <c>not null</c>); null means unknown, never "nullable".
/// <see cref="Description"/> and <see cref="Pii"/> are the author's intent (a column mark is written only when set).
/// <see cref="InheritedPii"/> is set by <c>LineageGraph.PiiClosure</c> on a column derived from a pii column that
/// is not marked itself; it is computed, never written back to YAML.</summary>
public sealed record ManifestColumn
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    [JsonPropertyName("nullable")] public bool? Nullable { get; init; }
    [JsonPropertyName("description")] public string? Description { get; init; }
    [JsonPropertyName("pii")] public bool? Pii { get; init; }
    [JsonPropertyName("inheritedPii")] public bool? InheritedPii { get; init; }
}

/// <summary>An entity a connection declares: its name, and its <c>columns:</c> contract when it has one (never
/// values).</summary>
public sealed record ManifestEntity
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("columnCount")] public int? ColumnCount { get; init; }
    [JsonPropertyName("columns")] public IReadOnlyList<ManifestColumn>? Columns { get; init; }
    /// <summary>The entity's <c>description:</c> and <c>owner:</c> in connections.yml, when set.</summary>
    [JsonPropertyName("description")] public string? Description { get; init; }
    [JsonPropertyName("owner")] public string? Owner { get; init; }
}

/// <summary>One DAG node. <see cref="Kind"/> is <c>source_load</c>, <c>pipeline</c>, <c>check</c> or
/// <c>sink_write</c>. <see cref="Connection"/>, <see cref="Entity"/>, <see cref="Connector"/> and
/// <see cref="Direction"/> (<c>read</c> or <c>write</c>) are set on source-load and sink-write nodes by
/// analysis.</summary>
public sealed record ManifestNode
{
    [JsonPropertyName("id")] public string Id { get; init; } = "";
    [JsonPropertyName("kind")] public string Kind { get; init; } = "";
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    /// <summary>The node's canonical name, what the author wrote and what every pz verb accepts next to
    /// <see cref="Name"/>: <c>raw.orders</c> (source load), <c>orders_enriched</c> (pipeline),
    /// <c>lake.orders_curated</c> (sink write), <c>orders_enriched:not_null(id,email)</c> (check). Show this one.
    /// Analysis only; null in a manifest file.</summary>
    [JsonPropertyName("label")] public string? Label { get; init; }
    [JsonPropertyName("dependsOn")] public IReadOnlyList<string> DependsOn { get; init; } = [];
    [JsonPropertyName("tags")] public IReadOnlyList<string> Tags { get; init; } = [];
    [JsonPropertyName("file")] public string? File { get; init; }
    [JsonPropertyName("connection")] public string? Connection { get; init; }
    [JsonPropertyName("entity")] public string? Entity { get; init; }
    [JsonPropertyName("connector")] public string? Connector { get; init; }
    [JsonPropertyName("direction")] public string? Direction { get; init; }
    /// <summary>The entity's own read options (source-load) or write options (sink-write), with the same
    /// fail-closed secret rule as <see cref="ManifestConnection.Settings"/>: only options the connector's schema
    /// declares and does not mark <c>writeOnly</c> (all nested levels), or location keys when it declares none;
    /// string values have credentials stripped. Keys sorted ordinally. Analysis only.</summary>
    [JsonPropertyName("options")] public JsonObject? Options { get; init; }
    /// <summary>The node's <c>description:</c> and <c>owner:</c>: a pipeline's sidecar, or the entity's block in
    /// connections.yml for a source-load or sink-write. Written only when set. Analysis only.</summary>
    [JsonPropertyName("description")] public string? Description { get; init; }
    [JsonPropertyName("owner")] public string? Owner { get; init; }
    /// <summary>A pipeline node's materialization, as the project spells it: <c>table</c>, <c>view</c> or
    /// <c>ephemeral</c>. Written only when set. Analysis only.</summary>
    [JsonPropertyName("materialization")] public string? Materialization { get; init; }
    /// <summary>The columns this node produces: a pipeline's bound output (set by a schema-binding analysis) or a
    /// source-load's declared contract. Null when unknown. Analysis only.</summary>
    [JsonPropertyName("outputSchema")] public IReadOnlyList<ManifestColumn>? OutputSchema { get; init; }
    /// <summary>Where each output column comes from, column by column (pipeline and sink-write nodes). Set only
    /// when output schemas are bound; null in a manifest file. Analysis only.</summary>
    [JsonPropertyName("lineage")] public NodeLineage? Lineage { get; init; }
    /// <summary>A check node: what it measures and the bound it holds, the same metric, unit and bound its
    /// run_results <c>observed</c> reports. Analysis only.</summary>
    [JsonPropertyName("check")] public ManifestCheck? Check { get; init; }
    /// <summary>A sink-write node with an event-time column: the column its run_results <c>dataAsOf</c> reports and how
    /// it was chosen. Null when the sink reports no data watermark. Analysis only.</summary>
    [JsonPropertyName("eventTime")] public ManifestEventTime? EventTime { get; init; }
}

/// <summary>A check as declared: its type, the columns it names, the metric its runs report with unit and bound, its
/// severity (<c>error</c> or <c>warn</c>) and whether a failure blocks the sinks downstream.</summary>
public sealed record ManifestCheck
{
    [JsonPropertyName("type")] public string Type { get; init; } = "";
    [JsonPropertyName("columns")] public IReadOnlyList<string> Columns { get; init; } = [];
    [JsonPropertyName("metric")] public string Metric { get; init; } = "";
    [JsonPropertyName("unit")] public string Unit { get; init; } = "";
    [JsonPropertyName("bound")] public FactBound Bound { get; init; } = new();
    [JsonPropertyName("severity")] public string Severity { get; init; } = "error";
    [JsonPropertyName("blocks")] public bool Blocks { get; init; }
}

/// <summary>A sink's event-time column: <see cref="Source"/> is <c>declared</c>, <c>freshness_check</c> or
/// <c>upstream</c>, as in <see cref="DataAsOf.Source"/>.</summary>
public sealed record ManifestEventTime
{
    [JsonPropertyName("column")] public string Column { get; init; } = "";
    [JsonPropertyName("source")] public string Source { get; init; } = "";
}

/// <summary>A declared connection. <see cref="Settings"/> holds only location settings as text: an option the
/// connector's schema marks <c>writeOnly</c> is never present, URL userinfo and secret-looking query parameters
/// are stripped, and a connector with no schema information yields a fixed allow-list of location keys.</summary>
public sealed record ManifestConnection
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("connector")] public string Connector { get; init; } = "";
    [JsonPropertyName("settings")] public Dictionary<string, string> Settings { get; init; } = [];
    /// <summary>The file that declares the connection, relative to the project directory. Analysis only.</summary>
    [JsonPropertyName("file")] public string? File { get; init; }
    /// <summary>The entities the connection declares, ordered by name. Analysis only.</summary>
    [JsonPropertyName("entities")] public IReadOnlyList<ManifestEntity>? Entities { get; init; }
    /// <summary>The connection's <c>description:</c> and <c>owner:</c>, when set. Analysis only.</summary>
    [JsonPropertyName("description")] public string? Description { get; init; }
    [JsonPropertyName("owner")] public string? Owner { get; init; }
}
