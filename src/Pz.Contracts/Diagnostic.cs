namespace Pz.Contracts;

/// <summary>A position in a text file: 1-based line, 1-based column counted in UTF-16 code units.</summary>
public readonly record struct DiagnosticPosition(int Line, int Col);

/// <summary>A range in a text file; <see cref="End"/> is exclusive.</summary>
public readonly record struct DiagnosticRange(DiagnosticPosition Start, DiagnosticPosition End);

/// <summary>A file and, when the producer knows it, the range inside it. <see cref="File"/> is project-relative.</summary>
public sealed record DiagnosticLocation(string File, DiagnosticRange? Range);

/// <summary>One text replacement of a fix. A null <see cref="Range"/> creates <see cref="File"/> with
/// <see cref="NewText"/> as its whole content.</summary>
public sealed record DiagnosticEdit(string File, DiagnosticRange? Range, string NewText);

/// <summary>One way to resolve a diagnostic: a title and non-overlapping edits that together are total.</summary>
public sealed record DiagnosticFix(string Title, IReadOnlyList<DiagnosticEdit> Edits);

/// <summary>Another place that takes part in a diagnostic.</summary>
public sealed record DiagnosticRelated(string File, DiagnosticRange? Range, string Message);

/// <summary>The wire form of one error or warning: code, message, optional file and line, and the next step
/// (<c>next_step</c> in an envelope's <c>errors</c>, <c>hint</c> in a <c>warnings</c> array). The members after
/// <see cref="Hint"/> are optional and written only when set, so a diagnostic that carries none of them has the
/// same bytes it always had. <see cref="File"/> and <see cref="Line"/> stay filled for consumers that read only
/// them.</summary>
public sealed record Diagnostic(string Code, string Message, string? File, int? Line, string? Hint)
{
    private static readonly IReadOnlyDictionary<string, string> NoParams = new Dictionary<string, string>();

    public DiagnosticLocation? Location { get; init; }

    public string? NodeId { get; init; }

    public IReadOnlyList<DiagnosticRelated> Related { get; init; } = [];

    /// <summary>The values the message was built from (never connection text or SQL).</summary>
    public IReadOnlyDictionary<string, string> Params { get; init; } = NoParams;

    /// <summary><c>fp1:</c> plus 16 hex characters: groups the same diagnostic across projects.</summary>
    public string? Fingerprint { get; init; }

    public IReadOnlyList<DiagnosticFix> Fixes { get; init; } = [];

    /// <summary>Set on a run failure: true when running again with no change can succeed (a transient remote, a
    /// timeout, an open breaker), false when something must change first. Null (not written) elsewhere.</summary>
    public bool? Retryable { get; init; }

    /// <summary>The code's page on the docs site (<see cref="ErrorDocs.UrlFor"/>). Set on a run failure; null (not
    /// written) elsewhere, where a consumer builds the same URL from <see cref="Code"/>.</summary>
    public string? DocsUrl { get; init; }
}

/// <summary>Links from an error code to its documentation.</summary>
public static class ErrorDocs
{
    /// <summary>The code's page: <c>https://pipelinez.dev/errors/pz0501/</c> (page slugs are lowercase).</summary>
    public static string UrlFor(string code)
    {
        ArgumentNullException.ThrowIfNull(code);
        return $"https://pipelinez.dev/errors/{code.ToLowerInvariant()}/";
    }
}
