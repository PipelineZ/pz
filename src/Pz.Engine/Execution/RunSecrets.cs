namespace Pz.Engine.Execution;

/// <summary>The values a run must never print: what the project read from its environment and the credential
/// settings of its connections. A run failure's diagnostic message masks these and keeps every other literal, so a
/// conversion error says which value failed to convert. <see cref="MaskAllLiterals"/> keeps the older rule (every
/// quoted literal masked) for a project that marks columns <c>redact</c> or <c>pii</c>, since a conversion error can
/// echo a cell value.</summary>
public sealed class RunSecrets
{
    /// <summary>A value shorter than this is masked only where it is a whole quoted literal: masking every <c>1</c> or
    /// <c>dbo</c> in a message would hide the message, and so short a secret protects nothing anyway.</summary>
    public const int MinSubstringLength = 4;

    private RunSecrets(IReadOnlyList<string> values, bool maskAllLiterals)
    {
        Values = values;
        MaskAllLiterals = maskAllLiterals;
    }

    /// <summary>Longest first, so a secret that contains another is masked whole.</summary>
    public IReadOnlyList<string> Values { get; }

    public bool MaskAllLiterals { get; }

    public static RunSecrets Create(IEnumerable<string> values, bool maskAllLiterals) =>
        new([.. values.Where(v => v.Length > 0).Distinct(StringComparer.Ordinal)
                .OrderByDescending(v => v.Length).ThenBy(v => v, StringComparer.Ordinal)],
            maskAllLiterals);
}
