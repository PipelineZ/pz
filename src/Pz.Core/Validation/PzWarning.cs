namespace Pz.Core.Validation;

/// <summary>A non-blocking validation warning. Same shape and PZ#### discipline as
/// <see cref="PzError"/> (code, file, cause, next-step hint), but flows back through
/// <c>CompiledDag.Warnings</c> instead of throwing — warnings never change the exit code
/// and never block a run.</summary>
public sealed record PzWarning(string Code, string Message, string? File, int? Line, string? Hint)
{
    private static readonly IReadOnlyDictionary<string, string> NoParams = new Dictionary<string, string>();

    public PzSpan? Range { get; init; }

    public IReadOnlyDictionary<string, string> Params { get; init; } = NoParams;

    public IReadOnlyList<PzFix> Fixes { get; init; } = [];
}
