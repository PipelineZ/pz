using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace Pz.Contracts;

/// <summary>The grouping fingerprints: <c>fp1:</c> plus the first 16 lowercase hex characters of a SHA-256. The
/// node name, node id and project are deliberately never part of the text, so one failure groups across projects.
/// Both algorithms are stability contracts: a consumer stores the values.</summary>
public static class Fingerprint
{
    /// <summary>A failed node: SHA-256 of <c>v1|code|class|node kind|connector type or "-"</c>.</summary>
    public static string ForFailure(string code, string failureClass, string nodeKind, string? connectorType) =>
        Hash(string.Create(CultureInfo.InvariantCulture,
            $"v1|{code}|{failureClass}|{nodeKind}|{(string.IsNullOrEmpty(connectorType) ? "-" : connectorType)}"));

    /// <summary>A diagnostic: SHA-256 of the code, node kind and connector type (<c>-</c> when absent), then the
    /// <c>key=value</c> parameters sorted by key, one per line. The message is not part of it.</summary>
    public static string ForDiagnostic(string code, string? nodeKind, string? connectorType,
        IReadOnlyDictionary<string, string> parameters)
    {
        var text = new StringBuilder(code).Append('\n')
            .Append(string.IsNullOrEmpty(nodeKind) ? "-" : nodeKind).Append('\n')
            .Append(string.IsNullOrEmpty(connectorType) ? "-" : connectorType);
        foreach (var key in parameters.Keys.Order(StringComparer.Ordinal))
        {
            text.Append('\n').Append(key).Append('=').Append(parameters[key]);
        }

        return Hash(text.ToString());
    }

    private static string Hash(string text) =>
        "fp1:" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)))[..16];
}
