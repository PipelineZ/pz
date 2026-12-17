using Pz.Contracts;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.Preview;
using Pz.Engine.State;
using Pz.Host;
using Pz.PackageManagement.Hosting;

namespace Pz.Mcp;

/// <summary>The Pz.Cli-resident composition pz's MCP handlers need, injected by McpCommand
/// (dependency inversion: Pz.Cli references Pz.Mcp, never the reverse). Tests inject fakes or
/// the real Pz.Cli implementations — tests/Pz.Mcp.Tests references Pz.Cli for exactly this.</summary>
public sealed class CliServices
{
    /// <summary>The composition root handlers open the connector registry, the project session and the run
    /// through (pz_run and pz_retry run on it directly). Temporary: it goes away with this class once the handlers
    /// take the host directly.</summary>
    public required PzHost Host { get; init; }

    /// <summary>Resolves this project's state backend (local/HTTP/SQL Server per project.yml's
    /// <c>state:</c>) and hands back the three keyed-state façades plus the run-artifact store —
    /// wired by McpCommand via <see cref="PzHost.OpenState(PzProject, string, string?, CancellationToken)"/>, which the caller must run
    /// <c>EnsureSchema()</c> on first. May throw <c>PzConfigException</c> (bad state config) —
    /// pz_state is the one handler that catches it.</summary>
    public required Func<PzProject, string, McpStateStores> CreateStateStores { get; init; }

    /// <summary>Scaffolds a brand-new project: <c>(dir, name, templateId) -&gt; errors</c> (empty =
    /// success), wired by McpCommand to <c>Pz.Cli.Commands.InitCommand</c>'s real scaffolding logic.
    /// The <c>dir</c> argument is the absolute target directory (pz_init_project always scaffolds into
    /// the server's own project directory); <c>name</c> is the raw leaf argument pz init's own CLI
    /// contract expects (its project-name derivation stays InitCommand's, never reimplemented here).
    /// <c>templateId</c> is a built-in template's catalog id -- a <see langword="string"/> rather than
    /// InitCommand's own <c>TemplateCatalog</c> type because Pz.Mcp cannot reference Pz.Cli (the
    /// dependency runs the other way). The implementation pre-checks "directory is empty" itself and
    /// returns PZ0603 (<see cref="PzErrorCode.McpInitDirNotEmpty"/>) before touching anything.</summary>
    public required Func<string, string, string, IReadOnlyList<PzError>> InitProject { get; init; }

    /// <summary>Wired by McpCommand to Pz.Cli's <c>PreviewFresh</c>, which compiles the current project and
    /// computes one node in a throwaway in-memory DuckDB (never a sink, never state). Only the fresh path
    /// lives behind this seam; reading a finished run's staging is Pz.Engine code the handler calls directly.
    /// A failure comes back in <see cref="McpPreviewOutcome.Errors"/>, never as an exception.</summary>
    public required Func<McpPreviewRequest, CancellationToken, Task<McpPreviewOutcome>> PreviewAsync { get; init; }
}

/// <summary>The fresh-preview request shape shared with <see cref="CliServices.PreviewAsync"/>: the bounds are
/// already validated by <see cref="Handlers.DataTools"/>. <see cref="VarsJson"/> is the raw JSON object of var
/// overrides, as <c>pz preview --vars</c> takes it.</summary>
public sealed record McpPreviewRequest(string ProjectDir, string Node, int Limit, int Slice, string? VarsJson);

/// <summary>Exactly one of <see cref="Result"/> (a sample) or a non-empty <see cref="Errors"/>.</summary>
public sealed record McpPreviewOutcome(PreviewResult? Result, IReadOnlyList<PzError> Errors);

/// <summary>The state seams pz_state (and pz_run/pz_retry) need — a same-shaped
/// projection of Pz.Cli's internal <c>StateBackends</c> record, stripped of the fields only the CLI's
/// own console rendering uses (<c>Description</c>, <c>EventSink</c>, <c>EnsureSchema</c> — already
/// invoked once by the time this record exists).</summary>
public sealed record McpStateStores(
    WatermarkStore Watermarks, SyncStateStore SyncState, SchemaBaselineStore Schemas, IRunArtifactStore Artifacts);
