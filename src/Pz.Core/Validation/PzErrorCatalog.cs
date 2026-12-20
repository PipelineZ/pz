namespace Pz.Core.Validation;

/// <summary>One error code: its value, the <see cref="PzErrorCode"/> const name, the area its number
/// range belongs to, what triggers it (<see cref="Description"/>), what to do (<see cref="Fix"/>) and whether running
/// again with no change can succeed (<see cref="Retryable"/>: <c>yes</c>, <c>no</c>, or <c>depends</c> when the code
/// covers both and the failure itself decides).</summary>
public sealed record PzErrorCatalogEntry(string Code, string Name, string Area, string Description)
{
    public string Fix { get; init; } = "";

    public string Retryable { get; init; } = "no";

    /// <summary>The code's page on the docs site.</summary>
    public string DocsUrl => PzErrorCatalog.DocsUrl(Code);
}

/// <summary>The offline catalog of every <see cref="PzErrorCode"/>, behind `pz explain` and the
/// `pz_explain` MCP tool. The entries live in PzErrorCatalog.Generated.cs, rebuilt from PzErrorCode.cs
/// by a test (PZ_UPDATE_CATALOG=1 rewrites it); this file holds the lookup. Plain static data, no
/// reflection, so it is Native AOT safe. Codes are unique, so the catalog has one entry per code.</summary>
public static partial class PzErrorCatalog
{
    private static readonly Lazy<IReadOnlyDictionary<string, PzErrorCatalogEntry>> ByCode = new(() =>
        Entries.ToDictionary(e => e.Code, StringComparer.Ordinal));

    /// <summary>Where every code's page lives: <c>https://pipelinez.dev/errors/pz0501/</c>. The docs site lowercases
    /// page slugs, so the code is lowercased here too.</summary>
    public static string DocsUrl(string code) => $"https://pipelinez.dev/errors/{code.ToLowerInvariant()}/";

    /// <summary>Every entry, ordered by code.</summary>
    public static IReadOnlyList<PzErrorCatalogEntry> All => Entries;

    /// <summary>The entry for <paramref name="input"/> (<c>PZ0214</c>, <c>pz0214</c> or <c>0214</c>), or
    /// null when it names no known code.</summary>
    public static PzErrorCatalogEntry? Find(string? input) =>
        Normalize(input) is { } code && ByCode.Value.TryGetValue(code, out var entry) ? entry : null;

    /// <summary>The canonical <c>PZ####</c> form of <paramref name="input"/>, or null when it is not
    /// shaped like a code (four digits, optionally prefixed by <c>PZ</c>, any case).</summary>
    public static string? Normalize(string? input)
    {
        var text = input?.Trim();
        if (string.IsNullOrEmpty(text))
        {
            return null;
        }

        if (text.StartsWith("PZ", StringComparison.OrdinalIgnoreCase))
        {
            text = text[2..];
        }

        return text.Length == 4 && text.All(char.IsAsciiDigit) ? "PZ" + text : null;
    }

    /// <summary>The known code one edit away from <paramref name="input"/>, for a "did you mean".</summary>
    public static string? NearestCode(string? input) =>
        string.IsNullOrWhiteSpace(input)
            ? null
            : NearMiss.Find(Entries.Select(e => e.Code), Normalize(input) ?? input.Trim().ToUpperInvariant());
}
