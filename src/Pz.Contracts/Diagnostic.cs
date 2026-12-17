namespace Pz.Contracts;

/// <summary>The wire form of one error or warning: code, message, optional file and line, and the next step
/// (<c>next_step</c> in an envelope's <c>errors</c>, <c>hint</c> in a <c>warnings</c> array).</summary>
public sealed record Diagnostic(string Code, string Message, string? File, int? Line, string? Hint);
