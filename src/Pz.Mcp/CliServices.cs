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
    /// <summary>The composition root handlers open the connector registry through. Temporary: it goes away
    /// with this class once the handlers take the host directly.</summary>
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

    /// <summary>Wired by McpCommand to a Pz.Cli adapter that mirrors <c>RunCommand.Execute</c>'s
    /// composition (load+compile, <c>RunSelection.Resolve</c>, <c>RunCommand.ExecuteRun</c>) -- see
    /// <see cref="ExecutionTools"/>'s doc comment for the full contract, including the PZ0604
    /// (<see cref="PzErrorCode.McpRunLockHeld"/>) pre-check the adapter runs before touching anything.
    /// <see cref="McpRunOutcome.Errors"/> non-empty means the run never started (config/selection/lock
    /// error); an empty list with a non-Ok <see cref="McpRunOutcome.ExitCode"/> means the run DID start
    /// but ended in node failures or an orchestrator-level fatal -- both are "ok" MCP calls whose result
    /// payload reports the real outcome.</summary>
    public required Func<McpRunRequest, CancellationToken, Task<McpRunOutcome>> RunAsync { get; init; }

    /// <summary>Wired by McpCommand to a Pz.Cli adapter built on <c>RetryCommand.BuildRetryPlan</c> (the
    /// same extracted core `pz retry` itself calls) -- see <see cref="ExecutionTools"/>. A "nothing
    /// to retry" outcome (the prior run already succeeded, or every retryable node has since changed) is
    /// NOT an error: <see cref="McpRunOutcome.ExitCode"/> is <c>ExitCodes.Ok</c>, <see cref="McpRunOutcome.Errors"/>
    /// is empty, and <see cref="McpRunOutcome.Note"/> carries the same message `pz retry` would have
    /// printed to stdout.</summary>
    public required Func<string /*projectDir*/, bool /*fullRefresh*/, CancellationToken, Task<McpRunOutcome>> RetryAsync { get; init; }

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

/// <summary>The pz_run/pz_retry request shape shared with <see cref="CliServices.RunAsync"/> --
/// <see cref="FlowNames"/> mirrors `pz run <name>...`'s positional argument (empty means none given),
/// <see cref="All"/> mirrors `--all`. Passing both non-empty is a <see cref="PzErrorCode.SelectionConflict"/>
/// the underlying <c>RunSelection.Resolve</c> call already reports -- this record does not itself
/// validate that; it is a plain data carrier. <see cref="Select"/> is <c>--select</c>'s grammar and
/// <see cref="VarsJson"/> the raw <c>--vars</c> JSON object; both null when not given.</summary>
public sealed record McpRunRequest(
    string ProjectDir, string[] FlowNames, bool All, bool FullRefresh, string? Select = null, string? VarsJson = null);

/// <summary>The outcome <see cref="CliServices.RunAsync"/>/<see cref="CliServices.RetryAsync"/> hand back
/// to <see cref="ExecutionTools"/>.
///
/// <see cref="Note"/> carries a successful outcome that is not a fresh run: <c>pz_retry</c>'s "nothing
/// to retry" has ExitCode Ok and no errors, and the result envelope must say so explicitly rather than
/// silently re-describing whatever run <see cref="McpStateStores.Artifacts"/>'s <c>ReadLatest()</c>
/// happens to hold. Null for a real run/retry.
///
/// <see cref="Notices"/>/<see cref="Warnings"/> carry the DagCompiler-produced compile notices and
/// <see cref="Pz.Core.Dag.CompiledDag.Warnings"/> that <c>RunCommand.Execute</c> and
/// <c>VerifyTools.CompileAsync</c> surface, so the adapters do not drop them. Null wherever no compile
/// succeeded (a lock/selection/dry-compile/config refusal); <see cref="ExecutionTools"/> treats null as
/// empty when rendering.
///
/// <see cref="RunId"/> is the id of the run the adapter actually performed, captured off its
/// <c>onRunId</c> callback the instant the run begins. Re-reading <c>ReadLatest()</c> afterwards would
/// report a DIFFERENT run whenever another run's artifacts sort newer by the time the envelope is
/// built. Null where no run executed (a refusal, or <c>pz_retry</c>'s "nothing to retry"), in which
/// case <see cref="ExecutionTools"/> falls back to <c>ReadLatest()</c>.</summary>
public sealed record McpRunOutcome(
    int ExitCode,
    IReadOnlyList<PzError> Errors,
    string? Note = null,
    IReadOnlyList<string>? Notices = null,
    IReadOnlyList<PzWarning>? Warnings = null,
    string? RunId = null);

/// <summary>The state seams pz_state (and pz_run/pz_retry) need — a same-shaped
/// projection of Pz.Cli's internal <c>StateBackends</c> record, stripped of the fields only the CLI's
/// own console rendering uses (<c>Description</c>, <c>EventSink</c>, <c>EnsureSchema</c> — already
/// invoked once by the time this record exists).</summary>
public sealed record McpStateStores(
    WatermarkStore Watermarks, SyncStateStore SyncState, SchemaBaselineStore Schemas, IRunArtifactStore Artifacts);
