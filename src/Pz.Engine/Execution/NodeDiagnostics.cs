using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>A failed node's <see cref="NodeDiagnostic"/> in the published diagnostic shape, the one object the run
/// events (<c>node_completed.diagnostic</c>, <c>run_completed.firstError</c>) and run_results.json
/// (<c>nodes[].error.diagnostic</c>, <c>first_error</c>) carry.</summary>
public static class NodeDiagnostics
{
    /// <summary>The first failed node, in <paramref name="results"/> order, that has a diagnostic (a code): what
    /// run_completed and run_results.json name as the run's first failure.</summary>
    public static NodeResult? FirstFailure(IEnumerable<NodeResult> results) =>
        results.FirstOrDefault(r => r is { Status: NodeStatus.Failed, Error: not null });

    /// <summary>Every failure, whatever path built it (a check's offending values, a timeout, a breaker), passes
    /// through the run's secret set before it leaves the engine: the diagnostic's message and hint, and the legacy
    /// message too, which is otherwise left as it was (a message with no secret value in it is unchanged).</summary>
    public static NodeResult MaskSecrets(NodeResult result, RunSecrets? secrets)
    {
        if (secrets is null)
        {
            return result;
        }

        // Every free text a node result carries to run_results.json and node_completed: the error (message and
        // hint), its structured diagnostic, and a warn check's findings (sampled rows, like a failing check's).
        // Label and blockedBy are names from the project's own config, never values.
        string? Mask(string? text) => text is null ? null : NativeStatementRedactor.MaskSecrets(text, secrets);
        return result with
        {
            Error = result.Error is not { } error ? null : error with { Message = Mask(error.Message)!, Hint = Mask(error.Hint) },
            Diagnostic = result.Diagnostic is not { } d ? null : d with
            {
                Message = Mask(d.Message)!,
                Hint = Mask(d.Hint),
            },
            Warning = Mask(result.Warning),
        };
    }

    /// <summary>A profile's cell values (min, max, median, frequent values) with every run secret masked: they are row
    /// values, and reach run_results.json and the profile_computed event.</summary>
    public static Pz.Contracts.NodeProfile MaskSecrets(Pz.Contracts.NodeProfile profile, RunSecrets? secrets)
    {
        if (secrets is null)
        {
            return profile;
        }

        // A second pass over what the runner already masked whole before cutting: a column whose values touch a
        // run secret also loses its mean, which is derived from them.
        string? Mask(string? text) => text is null ? null : NativeStatementRedactor.MaskSecrets(text, secrets);
        return profile with
        {
            Columns = [.. profile.Columns.Select(c =>
            {
                var masked = c with
                {
                    Min = Mask(c.Min),
                    Max = Mask(c.Max),
                    P50 = Mask(c.P50),
                    TopK = c.TopK is null ? null : [.. c.TopK.Select(t => t with { Value = Mask(t.Value)! })],
                };
                var meanText = c.Mean?.ToString("R", System.Globalization.CultureInfo.InvariantCulture);
                var touched = masked.Min != c.Min || masked.Max != c.Max || masked.P50 != c.P50
                    || (c.TopK is { } top && top.Where((t, i) => t.Value != masked.TopK![i].Value).Any())
                    || (meanText is not null && Mask(meanText) != meanText);
                return touched ? masked with { Mean = null } : masked;
            })],
        };
    }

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
            Location = d.File is { } file && d.Range is not null ? new DiagnosticLocation(file, ToRange(d.Range)) : null,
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
