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
    [JsonPropertyName("dependsOn")] public IReadOnlyList<string> DependsOn { get; init; } = [];
    [JsonPropertyName("tags")] public IReadOnlyList<string> Tags { get; init; } = [];
    [JsonPropertyName("file")] public string? File { get; init; }
    [JsonPropertyName("connection")] public string? Connection { get; init; }
    [JsonPropertyName("entity")] public string? Entity { get; init; }
    [JsonPropertyName("connector")] public string? Connector { get; init; }
    [JsonPropertyName("direction")] public string? Direction { get; init; }
}

/// <summary>A declared connection. <see cref="Settings"/> holds only location settings as text: an option the
/// connector's schema marks <c>writeOnly</c> is never present, URL userinfo and secret-looking query parameters
/// are stripped, and a connector with no schema information yields a fixed allow-list of location keys.</summary>
public sealed record ManifestConnection
{
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("connector")] public string Connector { get; init; } = "";
    [JsonPropertyName("settings")] public Dictionary<string, string> Settings { get; init; } = [];
}
