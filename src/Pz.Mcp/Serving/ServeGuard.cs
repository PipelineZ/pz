using System.Net;
using System.Security.Cryptography;
using System.Text;
using Pz.Core.Validation;

namespace Pz.Mcp.Serving;

/// <summary>Who may talk to `pz serve --http`: the listen-address rule, the bearer token, and the Origin/Host
/// checks that keep a web page in the operator's browser from driving a loopback server (DNS rebinding and
/// cross-site POSTs). Pure functions over header values, so the rules are tested without a socket. The token is
/// compared in constant time and never appears in a message.</summary>
public sealed class ServeGuard
{
    private readonly byte[]? _tokenHash;
    private readonly string[] _allowedOrigins;
    private readonly bool _loopbackListener;

    /// <param name="token">The bearer token; null means no authentication (loopback only).</param>
    /// <param name="allowedOrigins">Origins (scheme://host[:port]) accepted besides loopback pages on a loopback listener.</param>
    public ServeGuard(string listenHost, string? token, IReadOnlyList<string>? allowedOrigins = null)
    {
        _loopbackListener = IsLoopbackHost(listenHost);
        _tokenHash = string.IsNullOrEmpty(token) ? null : SHA256.HashData(Encoding.UTF8.GetBytes(token));
        _allowedOrigins = [.. (allowedOrigins ?? []).Select(o => o.TrimEnd('/'))];
    }

    /// <summary>True for <c>localhost</c> and the loopback IP literals; any other name or address (including
    /// <c>0.0.0.0</c> and <c>::</c>) is reachable from elsewhere.</summary>
    public static bool IsLoopbackHost(string host)
    {
        var bare = host.Trim('[', ']');
        return bare.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
            (IPAddress.TryParse(bare, out var address) && IPAddress.IsLoopback(address));
    }

    /// <summary>PZ0616 when <paramref name="listenHost"/> is not loopback and no token is configured; null when the
    /// server may start.</summary>
    public static PzError? CheckListen(string listenHost, string? token) =>
        IsLoopbackHost(listenHost) || !string.IsNullOrEmpty(token)
            ? null
            : new PzError(PzErrorCode.ServeListenRefused,
                $"refusing to listen on '{listenHost}': it is not a loopback address and no bearer token is set", null, null,
                "set PZ_SERVE_TOKEN (or pass --token-file) so every request must carry it, or listen on 127.0.0.1");

    /// <summary>Null when the request may proceed; otherwise the HTTP status and the reason (a PZ0617 message that
    /// names the check, never the token).</summary>
    public (int Status, string Message)? Evaluate(string? hostHeader, string? originHeader, string? authorization)
    {
        if (_loopbackListener && hostHeader is { Length: > 0 } && !IsLoopbackHost(HostOnly(hostHeader)))
        {
            return (403, $"{PzErrorCode.ServeRequestRefused}: Host '{hostHeader}' is not a loopback name; this server listens on loopback only");
        }

        if (originHeader is { Length: > 0 } && !OriginAllowed(originHeader))
        {
            return (403, $"{PzErrorCode.ServeRequestRefused}: Origin '{originHeader}' is not allowed; list it with --allow-origin");
        }

        if (_tokenHash is not null && !TokenMatches(authorization))
        {
            return (401, $"{PzErrorCode.ServeRequestRefused}: send 'Authorization: Bearer <token>' (the server's PZ_SERVE_TOKEN)");
        }

        return null;
    }

    private bool OriginAllowed(string origin)
    {
        var normalized = origin.TrimEnd('/');
        if (_allowedOrigins.Contains(normalized, StringComparer.OrdinalIgnoreCase)) { return true; }
        return _loopbackListener && Uri.TryCreate(normalized, UriKind.Absolute, out var uri) && IsLoopbackHost(uri.Host);
    }

    private bool TokenMatches(string? authorization)
    {
        const string scheme = "Bearer ";
        if (authorization is null || !authorization.StartsWith(scheme, StringComparison.OrdinalIgnoreCase)) { return false; }
        var presented = SHA256.HashData(Encoding.UTF8.GetBytes(authorization[scheme.Length..].Trim()));
        return CryptographicOperations.FixedTimeEquals(presented, _tokenHash!);
    }

    private static string HostOnly(string hostHeader)
    {
        if (hostHeader.StartsWith('[')) { var end = hostHeader.IndexOf(']'); return end > 0 ? hostHeader[..(end + 1)] : hostHeader; }
        var colon = hostHeader.LastIndexOf(':');
        return colon > 0 ? hostHeader[..colon] : hostHeader;
    }
}
