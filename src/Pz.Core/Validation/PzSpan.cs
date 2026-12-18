namespace Pz.Core.Validation;

/// <summary>A position in a text file: 1-based line, 1-based column counted in UTF-16 code units.</summary>
public readonly record struct PzPosition(int Line, int Col);

/// <summary>A range in a text file; <see cref="End"/> is exclusive.</summary>
public readonly record struct PzSpan(PzPosition Start, PzPosition End);

/// <summary>One text replacement of a <see cref="PzFix"/>. <see cref="File"/> is project-relative. A null
/// <see cref="Range"/> creates the file with <see cref="NewText"/> as its whole content.</summary>
public sealed record PzEdit(string File, PzSpan? Range, string NewText);

/// <summary>One way to resolve a diagnostic: a title and a set of non-overlapping edits that together are
/// total, never a guess.</summary>
public sealed record PzFix(string Title, IReadOnlyList<PzEdit> Edits);

/// <summary>Another place that takes part in a diagnostic (every reader of a shared source, say).</summary>
public sealed record PzRelated(string File, PzSpan? Range, string Message);
