using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>The one conversion from the core's <see cref="PzError"/>/<see cref="PzWarning"/> to the wire
/// <see cref="Diagnostic"/>, shared by every front end and by <see cref="HostResult{T}.Errors"/>.
/// <see cref="Diagnostic.File"/> and <see cref="Diagnostic.Line"/> are exactly the error's own, so the console text
/// <see cref="DiagnosticText.Format"/> prints is what <see cref="PzError.ToString"/> always printed; the range travels
/// in <see cref="Diagnostic.Location"/>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class DiagnosticMapper
{
    public static Diagnostic From(PzError e) => new(e.Code, e.Message, e.File, e.Line, e.Hint)
    {
        Location = Location(e.File, e.Range),
        NodeId = e.NodeId,
        Related = [.. e.Related.Select(r => new DiagnosticRelated(r.File, Range(r.Range), r.Message))],
        Params = e.Params,
        Fingerprint = e.Params.Count > 0 ? Fingerprint.ForDiagnostic(e.Code, null, null, e.Params) : null,
        Fixes = Fixes(e.Fixes),
    };

    public static Diagnostic From(PzWarning w) => new(w.Code, w.Message, w.File, w.Line, w.Hint)
    {
        Location = Location(w.File, w.Range),
        Params = w.Params,
        Fingerprint = w.Params.Count > 0 ? Fingerprint.ForDiagnostic(w.Code, null, null, w.Params) : null,
        Fixes = Fixes(w.Fixes),
    };

    public static IReadOnlyList<Diagnostic> From(IEnumerable<PzError> errors) => [.. errors.Select(From)];

    /// <summary>The core error a diagnostic came from, with every member it carries: the inverse of
    /// <see cref="From(PzError)"/>, for a front end that still handles errors as <see cref="PzValidationException"/>.</summary>
    public static PzError ToError(Diagnostic d) => new(d.Code, d.Message, d.File, d.Line, d.Hint)
    {
        Range = Span(d.Location?.Range),
        NodeId = d.NodeId,
        Related = [.. d.Related.Select(r => new PzRelated(r.File, Span(r.Range), r.Message))],
        Params = d.Params,
        Fixes = [.. d.Fixes.Select(f => new PzFix(f.Title,
            [.. f.Edits.Select(e => new PzEdit(e.File, Span(e.Range), e.NewText))]))],
    };

    public static IReadOnlyList<PzError> ToErrors(IEnumerable<Diagnostic> diagnostics) => [.. diagnostics.Select(ToError)];

    private static PzSpan? Span(DiagnosticRange? range) => range is { } r
        ? new PzSpan(new PzPosition(r.Start.Line, r.Start.Col), new PzPosition(r.End.Line, r.End.Col))
        : null;

    private static DiagnosticLocation? Location(string? file, PzSpan? range) =>
        file is not null && range is not null ? new DiagnosticLocation(file, Range(range)) : null;

    private static DiagnosticRange? Range(PzSpan? span) => span is { } s
        ? new DiagnosticRange(new DiagnosticPosition(s.Start.Line, s.Start.Col),
            new DiagnosticPosition(s.End.Line, s.End.Col))
        : null;

    private static IReadOnlyList<DiagnosticFix> Fixes(IReadOnlyList<PzFix> fixes) =>
        [.. fixes.Select(f => new DiagnosticFix(f.Title,
            [.. f.Edits.Select(e => new DiagnosticEdit(e.File, Range(e.Range), e.NewText))]))];
}
