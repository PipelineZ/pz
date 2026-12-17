using System.Diagnostics;
using Pz.Diagnostics.Otel;

namespace Pz.Host;

/// <summary>The run's root span and the caller's trace context it may hang from.</summary>
internal static class RunTrace
{
    /// <summary>The caller's trace context from <c>TRACEPARENT</c> / <c>TRACESTATE</c> (the OpenTelemetry
    /// environment-carrier convention), so a run started by an orchestrator joins that orchestrator's trace
    /// instead of opening one of its own. The caller's sampling decision is honored: an unsampled parent (flags
    /// <c>00</c>) means pz exports no spans for the run, metrics still flow. Null when unset. An unparseable value comes back through
    /// <paramref name="invalidNote"/> and is ignored: a malformed header must never fail a run.</summary>
    internal static ActivityContext? ResolveTraceParent(string? traceparent, string? tracestate, out string? invalidNote)
    {
        invalidNote = null;
        if (string.IsNullOrWhiteSpace(traceparent)) return null;
        var state = string.IsNullOrWhiteSpace(tracestate) ? null : tracestate.Trim();
        if (ActivityContext.TryParse(traceparent.Trim(), state, isRemote: true, out var context))
            return context;
        invalidNote = $"ignoring TRACEPARENT '{traceparent}': not a W3C traceparent, so this run starts its own trace";
        return null;
    }

    /// <summary>The run's root span, parented on the caller's context when there is one. A no-op null when no
    /// listener is registered (OTel not configured), like every other span in the engine. Back-dated to the run's
    /// first phase when a start time is given.</summary>
    internal static Activity? StartRunActivity(ActivityContext? parent, DateTimeOffset startTime = default) =>
        parent is { } context
            ? PzActivitySource.Instance.StartActivity("run", ActivityKind.Internal, context, startTime: startTime)
            : PzActivitySource.Instance.StartActivity("run", ActivityKind.Internal, default(ActivityContext),
                startTime: startTime);
}
