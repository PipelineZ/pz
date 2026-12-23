using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Host;

/// <summary>How a run ended. <see cref="Refused"/> means the run was turned away before or while setting up and
/// <see cref="HostResult{T}.Errors"/> says why (a front end maps it to a config error, or to a fatal one when
/// <see cref="HostResult{T}.IsFatal"/>); <see cref="NothingToRun"/> is a test run that found no check to execute
/// (<see cref="RunOutcome.Note"/> says so, and no run directory was made); the other three are the engine's own
/// verdict, or an exception that escaped the run (<see cref="Fatal"/>, with the mapped error in
/// <see cref="HostResult{T}.Errors"/>).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum RunExit
{
    Succeeded,
    NodeFailures,
    Fatal,
    Refused,
    NothingToRun,
}

/// <summary>What a run is. <see cref="Test"/> is `pz test`: only the project's checks (plus the ancestors they
/// need) execute, and nothing outside the run's own directory changes -- cdc datasets are read as plain snapshots
/// (no replication slot is touched), schema baselines are compared but never written, no watermark or sync token
/// advances, no retention sweep runs, no plan.json is written, the state schema is required rather than migrated,
/// and the run results say <c>"command": "test"</c> so a retry looks past them. <see cref="Sandbox"/> is
/// `pz run --sandbox`: the whole selected DAG runs (checks included) in its own directory under
/// <c>.pz/sandbox/</c>, every source read is capped at <see cref="RunRequest.Slice"/> rows, every sink output is
/// written to a DuckDB file in that directory instead of its real target, and state is read-only exactly as in a
/// test (cdc datasets read as snapshots, no watermark or sync advancement, no baseline written, no retention, no
/// plan.json). It additionally writes <c>change_report.json</c> (<see cref="RunOutcome.Report"/>), which is
/// information: the exit follows the nodes and checks alone. The run results say <c>"command": "sandbox"</c>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum RunMode
{
    Run,
    Test,
    Sandbox,
}

/// <summary>What one run executes. <see cref="Names"/>, <see cref="Select"/> and <see cref="All"/> choose the
/// nodes exactly as <see cref="PlanOptions"/> does, but a bare multi-flow project is refused (PZ0215); in
/// <see cref="RunMode.Test"/> only <see cref="Select"/> counts, and narrows which checks run.
/// <see cref="Retry"/> replaces the selection with a <see cref="ProjectSession.PlanRetryAsync"/> plan and skips
/// the dry-compile that call already made. <see cref="Telemetry"/> is where connector processes export (null:
/// off); the caller owns the exporters of its own process and starts them before the call.
/// <see cref="TraceParent"/>/<see cref="TraceState"/> are the raw <c>TRACEPARENT</c>/<c>TRACESTATE</c> values
/// the caller was started with.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RunRequest
{
    public RunMode Mode { get; init; } = RunMode.Run;

    public string[] Names { get; init; } = [];

    public string? Select { get; init; }

    public bool All { get; init; }

    public bool FailFast { get; init; }

    public bool NoLockCheck { get; init; }

    public bool FullRefresh { get; init; }

    public bool LogSql { get; init; }

    /// <summary><see cref="RunMode.Sandbox"/> only: the most rows each source read lands, 1 to 100000 (default
    /// 100); any other value is <see cref="Pz.Core.Validation.PzErrorCode.SandboxRequestInvalid"/>.</summary>
    public int? Slice { get; init; }

    /// <summary><see cref="RunMode.Sandbox"/> only: read each real sink's row count and put it next to the
    /// sandbox's in the change report. Reads the real target.</summary>
    public bool Compare { get; init; }

    /// <summary><see cref="RunMode.Sandbox"/> only: include up to 20 sampled rows per sink in the change report.
    /// Off, the report carries counts, schemas and checks only.</summary>
    public bool Samples { get; init; }

    /// <summary>Who started the run: an AI actor (MCP) never sees <c>pii: true</c> values in the change report's
    /// samples, as in every preview. Default human.</summary>
    public Pz.Engine.Preview.ActorKind Actor { get; init; } = Pz.Engine.Preview.ActorKind.Human;

    /// <summary>The effects hash (<c>sha256:...</c>, from <c>pz plan --json</c>) a person approved. The run recomputes the
    /// effects of its selection before any source is read and is refused (PZ0625) when they differ; policy.yml
    /// approval strategies (PZ0623) are satisfied only by a matching hash. Null: no approval given.</summary>
    public string? ApprovedPlan { get; init; }

    public TelemetryOptions? Telemetry { get; init; }

    public string? TraceParent { get; init; }

    public string? TraceState { get; init; }

    public RetryPlan? Retry { get; init; }

    /// <summary>Test seam: how long the renderer pump gets to drain after the bus closes. Default 5 s.</summary>
    internal TimeSpan? DrainTimeout { get; init; }
}

/// <summary>Where a run's events go. Ownership of the renderer transfers to the host: it is created after the
/// plan phase, pumped from the event bus, drained under a timeout and disposed (async first).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RunObserver(Func<IEventRenderer> CreateRenderer);

/// <summary><see cref="RunId"/> is the run directory's name, null when no run directory was made.
/// <see cref="Status"/> is the engine's verdict, null when the run never reached the engine.
/// <see cref="RunWarnings"/> are the non-blocking facts the run's events carried (schema drift under
/// <c>warn</c>, duplicate merge keys, lossy integer or ambiguous date inference), in the wording the console
/// prints them with; <see cref="Note"/> is a successful outcome that is not a run (<see cref="RunExit.NothingToRun"/>).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RunOutcome(
    string? RunId, RunExit Exit, RunStatus? Status, IReadOnlyList<NodeResult> Nodes)
{
    public IReadOnlyList<PzWarning> RunWarnings { get; init; } = [];

    public string? Note { get; init; }

    /// <summary>A sandbox run's change report, null for every other run.</summary>
    public Pz.Contracts.ChangeReport? Report { get; init; }

    /// <summary>True when the errors are an exception that escaped the run (mapped to a fatal error, or, for a retry,
    /// a state backend's config failure answered as a refusal), rather than a refusal while the run was setting up.
    /// A front end with no console reports these as errors of the call.</summary>
    public bool Escaped { get; init; }
}

/// <summary>`pz retry`'s input. <see cref="FullRefresh"/> ignores stored watermarks and sync state, so staged data
/// is not reused either. <see cref="RunId"/> names the run to retry; null retries the newest run that is not a
/// `pz test`.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RetryOptions(bool FullRefresh, string? RunId = null);

/// <summary>A retry that has something to run: the prior run, the nodes to execute, the staged data to reuse and
/// the sink writes to carry forward. Hand it to <see cref="RunRequest.Retry"/>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RetryPlan(
    PriorRun Prior, IReadOnlySet<NodeId> Selection, ReuseManifest Reuse, IReadOnlyList<NodeResult> CarriedForward);

/// <summary>Exactly one of <see cref="Plan"/> (a retry to run) or <see cref="NothingToRetry"/> (the message to say:
/// the prior run succeeded, or every node to retry has since changed). <see cref="ChangedNodeNotices"/> keep their
/// literal <c>note: </c> prefix and are data, not <see cref="HostMessage"/>s: a front end prints them as they are,
/// on both outcomes, before anything else about the retry.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RetryPlanResult(
    RetryPlan? Plan, string? NothingToRetry, IReadOnlyList<string> ChangedNodeNotices);
