using Pz.Core.Dag;
using Pz.Diagnostics.Rendering;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Host;

/// <summary>How a run ended. <see cref="Refused"/> means the run was turned away before or while setting up and
/// <see cref="HostResult{T}.Errors"/> says why (a front end maps it to a config error, or to a fatal one when
/// <see cref="HostResult{T}.IsFatal"/>); the other three are the engine's own verdict, or an exception that
/// escaped the run (<see cref="Fatal"/>, with the mapped error in <see cref="HostResult{T}.Errors"/>).</summary>
public enum RunExit
{
    Succeeded,
    NodeFailures,
    Fatal,
    Refused,
}

/// <summary>What one `pz run` executes. <see cref="Names"/>, <see cref="Select"/> and <see cref="All"/> choose the
/// nodes exactly as <see cref="PlanOptions"/> does, but a bare multi-flow project is refused (PZ0215).
/// <see cref="Telemetry"/> is where connector processes export (null: off); the caller owns the exporters of its
/// own process and starts them before the call. <see cref="TraceParent"/>/<see cref="TraceState"/> are the raw
/// <c>TRACEPARENT</c>/<c>TRACESTATE</c> values the caller was started with.</summary>
public sealed record RunRequest
{
    public string[] Names { get; init; } = [];

    public string? Select { get; init; }

    public bool All { get; init; }

    public bool FailFast { get; init; }

    public bool NoLockCheck { get; init; }

    public bool FullRefresh { get; init; }

    public bool LogSql { get; init; }

    public TelemetryOptions? Telemetry { get; init; }

    public string? TraceParent { get; init; }

    public string? TraceState { get; init; }

    /// <summary>Test seam: how long the renderer pump gets to drain after the bus closes. Default 5 s.</summary>
    internal TimeSpan? DrainTimeout { get; init; }

    /// <summary>A selection some other front end already resolved (`pz retry`, `pz test`, `pz mcp`): the run skips
    /// its own dry-compile and selection and executes exactly this.</summary>
    internal ResolvedRun? Resolved { get; init; }

    /// <summary>Called once with the run id, before anything in the run can fail.</summary>
    internal Action<string>? OnRunId { get; init; }

    /// <summary>The caller maps exceptions itself: nothing is caught, so an exception escapes <c>RunAsync</c>.</summary>
    internal bool PropagateExceptions { get; init; }
}

/// <summary>A run whose nodes are already chosen. <see cref="ReadOnly"/> is `pz test`: nothing outside the run's
/// own directory changes.</summary>
internal sealed record ResolvedRun(
    IReadOnlySet<NodeId>? Selection, ReuseManifest? Reuse, IReadOnlyList<NodeResult>? CarriedForward, bool ReadOnly);

/// <summary>Where a run's events go. Ownership of the renderer transfers to the host: it is created after the
/// plan phase, pumped from the event bus, drained under a timeout and disposed (async first).</summary>
public sealed record RunObserver(Func<IEventRenderer> CreateRenderer);

/// <summary><see cref="RunId"/> is the run directory's name, null when no run directory was made.
/// <see cref="Status"/> is the engine's verdict, null when the run never reached the engine.</summary>
public sealed record RunOutcome(
    string? RunId, RunExit Exit, RunStatus? Status, IReadOnlyList<NodeResult> Nodes);
