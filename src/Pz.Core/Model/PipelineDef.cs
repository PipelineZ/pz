namespace Pz.Core.Model;

public sealed record PipelineDef(string Name, string RawSql, string Materialization,
    IReadOnlyList<string> Tags, IReadOnlyList<CheckDef> Checks, string FilePath)
{
    /// <summary>Output columns the sidecar's <c>columns:</c> list marks <c>redact: true</c>, in file order.
    /// Read only by <c>pz preview</c>; not part of the pipeline NodeId.</summary>
    public IReadOnlyList<string> RedactedColumns { get; init; } = [];

    /// <summary>The sidecar's <c>description:</c> and <c>owner:</c>. Intent only: not part of any NodeId.</summary>
    public string? Description { get; init; }

    public string? Owner { get; init; }

    /// <summary>The sidecar's <c>columns:</c> entries with their <c>description</c>/<c>pii</c>, in file order.
    /// Intent only: not part of any NodeId.</summary>
    public IReadOnlyList<ColumnIntent> ColumnIntents { get; init; } = [];
    /// <summary><c>profile:</c> from the sidecar -- null when it declares none. Not part of the pipeline NodeId.</summary>
    public ProfileSpec? Profile { get; init; }
}

/// <summary><see cref="SampleValues"/> is the per-check PII opt-out override for sample-row reporting
/// on a failing check -- <c>null</c> when the check's YAML declared no <c>sample_values:</c> key,
/// meaning "inherit the project-wide <c>engine.check_samples</c> default" (resolved by
/// <c>DagCompiler</c> into <c>CheckNodeDef.SampleValues</c>, which defaults to <c>true</c>).
///
/// <see cref="Severity"/> is <c>severity:</c>: <c>error</c> (the default: violations fail the check node) or
/// <c>warn</c> (violations are reported and the check node succeeds). <see cref="Blocks"/> is <c>blocks:</c>:
/// <c>sink</c> (no sink write downstream of the checked pipeline runs while the check fails) or <c>none</c>; null
/// inherits <c>engine.check_blocks</c>. Neither is part of the check's NodeId.</summary>
public sealed record CheckDef(string Type, IReadOnlyList<string> Columns,
    IReadOnlyDictionary<string, object?> Options, bool? SampleValues = null)
{
    public string Severity { get; init; } = CheckSeverity.Error;

    public string? Blocks { get; init; }
}

/// <summary>The words of a check's <c>severity:</c> and <c>blocks:</c>.</summary>
public static class CheckSeverity
{
    public const string Error = "error";
    public const string Warn = "warn";
    public const string BlocksSink = "sink";
    public const string BlocksNone = "none";
}
