using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>A failed node's <see cref="NodeDiagnostic"/> in the published diagnostic shape, the one object the run
/// events (<c>node_completed.diagnostic</c>, <c>run_completed.firstError</c>) and run_results.json
/// (<c>nodes[].error.diagnostic</c>, <c>first_error</c>) carry.</summary>
public static class NodeDiagnostics
{
    /// <summary>Null for a node that did not fail.</summary>
    public static Diagnostic? ToContract(NodeResult? result)
    {
        if (result is not { Status: NodeStatus.Failed, Error: { } error })
        {
            return null;
        }

        var d = result.Diagnostic ?? new NodeDiagnostic(error.Message, error.Hint, error.File, error.Line, error.Range);
        return new Diagnostic(error.Code, d.Message, d.File, d.Line, d.Hint)
        {
            Location = d.File is { } file ? new DiagnosticLocation(file, ToRange(d.Range)) : null,
            NodeId = result.Id.Value,
            Fingerprint = result.ErrorFingerprint,
            Retryable = d.Retryable ?? FailureRetryability.For(error.Code, result.ErrorClass),
            DocsUrl = ErrorDocs.UrlFor(error.Code),
        };
    }

    private static DiagnosticRange? ToRange(PzSpan? span) => span is { } s
        ? new DiagnosticRange(new DiagnosticPosition(s.Start.Line, s.Start.Col), new DiagnosticPosition(s.End.Line, s.End.Col))
        : null;
}
