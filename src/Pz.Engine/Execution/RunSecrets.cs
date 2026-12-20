namespace Pz.Engine.Execution;

/// <summary>The values a run must never print, in two strengths. <see cref="Values"/> are credentials for certain
/// (what the project read from its environment, settings under a credential-named key, credential pairs inside a
/// setting): masked wherever they appear, inside other text too. <see cref="ConfigValues"/> are every other string a
/// connection is configured with (hosts, paths, account names): masked wherever they appear as a whole token, since
/// any of them may be a secret by another name, and masking one inside a longer word (<c>data</c> in
/// <c>metadata</c>) would only garble the message. An option word (lowercase letters only) is not one of them. A diagnostic message masks both sets and keeps every other
/// literal, so a conversion error says which value failed to convert. <see cref="MaskAllLiterals"/> keeps the older
/// rule (every quoted literal masked) for a project that marks columns <c>redact</c> or <c>pii</c>, since a
/// conversion error can echo a cell value.</summary>
public sealed class RunSecrets
{
    /// <summary>A value shorter than this is masked only where it is a whole quoted literal: masking every <c>1</c> or
    /// <c>dbo</c> in a message would hide the message, and so short a secret protects nothing anyway.</summary>
    public const int MinSubstringLength = 4;

    private RunSecrets(IReadOnlyList<string> values, IReadOnlyList<string> configValues, bool maskAllLiterals)
    {
        Values = values;
        ConfigValues = configValues;
        MaskAllLiterals = maskAllLiterals;
    }

    /// <summary>Credentials, longest first so a secret that contains another is masked whole.</summary>
    public IReadOnlyList<string> Values { get; }

    /// <summary>Every other configured string, longest first.</summary>
    public IReadOnlyList<string> ConfigValues { get; }

    public bool MaskAllLiterals { get; }

    public static RunSecrets Create(IEnumerable<string> values, bool maskAllLiterals) =>
        Create(values, [], maskAllLiterals);

    public static RunSecrets Create(IEnumerable<string> values, IEnumerable<string> configValues, bool maskAllLiterals)
    {
        var strong = Ordered(values);
        var strongSet = strong.ToHashSet(StringComparer.Ordinal);
        return new(strong, [.. Ordered(configValues).Where(v => !strongSet.Contains(v) && !IsOptionWord(v))],
            maskAllLiterals);
    }

    /// <summary>A configured value made only of lowercase letters and underscores (<c>skip</c>, <c>csv</c>,
    /// <c>append</c>, <c>incremental</c>) is an option word pz's own messages name, not where a secret hides: masking
    /// it would turn <c>on_status[0] (skip)</c> into <c>(***)</c>. A value under a credential-named key or from the
    /// environment is masked whatever it looks like.</summary>
    private static bool IsOptionWord(string value) => value.All(c => c is (>= 'a' and <= 'z') or '_');

    private static List<string> Ordered(IEnumerable<string> values) =>
        [.. values.Where(v => v.Length > 0).Distinct(StringComparer.Ordinal)
            .OrderByDescending(v => v.Length).ThenBy(v => v, StringComparer.Ordinal)];
}
