namespace Pz.Core.Validation;

/// <summary>The one classifier of credential-bearing key names: the MCP credential guard, the console's code-frame
/// masking and a run's secret set all ask it.</summary>
public static class SecretKeys
{
    /// <summary>Name segments that make a key secret-bearing wherever they appear (<c>client_secret</c>,
    /// <c>refresh_token</c>, <c>x-api-token</c>, <c>sig</c> of an Azure SAS).</summary>
    private static readonly HashSet<string> SecretWords = new(StringComparer.OrdinalIgnoreCase)
    {
        "password", "passwd", "pwd", "pass", "passphrase", "secret", "secrets", "token", "tokens", "credential",
        "credentials", "authorization", "cookie", "apikey", "sig", "signature", "connectionstring",
    };

    /// <summary>A last segment that says the value is where or what a thing is, never the secret itself
    /// (<c>token_url</c>, <c>token_pointer</c>, <c>key_path</c>, <c>idempotency_key_header</c>,
    /// <c>host_key_fingerprint</c>, <c>auth_type</c>).</summary>
    private static readonly HashSet<string> NotASecretSuffixes = new(StringComparer.OrdinalIgnoreCase)
    {
        "url", "uri", "pointer", "path", "file", "fingerprint", "header", "param", "name", "type", "ttl", "status",
        "method", "id", "prefix", "format", "location", "kind", "mode", "scope", "rotation", "inject", "user",
        "username", "email",
    };

    /// <summary>What a <c>key</c> segment means when one of these comes right before it: a column, not a
    /// credential (<c>primary_key</c>, <c>merge_key</c>, <c>partition_key</c>).</summary>
    private static readonly HashSet<string> NonSecretKeyQualifiers = new(StringComparer.OrdinalIgnoreCase)
    {
        "primary", "partition", "sort", "merge", "foreign", "unique", "join", "natural", "cluster", "clustering",
        "dedupe", "cursor", "idempotency", "cache", "lookup", "row", "shard", "hash", "group", "order",
        "distribution", "surrogate", "business", "composite", "item", "list", "map", "object", "s3",
    };

    /// <summary>Header-name segments that carry a credential in a <c>headers:</c> map (<c>X-Auth</c>,
    /// <c>X-Session</c>), on top of <see cref="SecretWords"/>.</summary>
    private static readonly HashSet<string> SecretHeaderWords = new(StringComparer.OrdinalIgnoreCase) { "auth", "session" };

    /// <summary>A key name split into lowercase segments at <c>_</c>, <c>-</c>, <c>.</c>, spaces and camelCase
    /// boundaries (<c>clientSecret</c> → client, secret).</summary>
    public static List<string> Segments(string key)
    {
        var parts = new List<string>();
        var current = new System.Text.StringBuilder();
        for (var i = 0; i < key.Length; i++)
        {
            var c = key[i];
            if (c is '_' or '-' or '.' or ' ' || (char.IsUpper(c) && i > 0 && char.IsLower(key[i - 1])))
            {
                if (current.Length > 0)
                {
                    parts.Add(current.ToString().ToLowerInvariant());
                    current.Clear();
                }

                if (c is '_' or '-' or '.' or ' ')
                {
                    continue;
                }
            }

            current.Append(c);
        }

        if (current.Length > 0)
        {
            parts.Add(current.ToString().ToLowerInvariant());
        }

        return parts;
    }

    /// <summary>Whether a key names a secret, by whole name segments rather than substrings: <c>password</c>,
    /// <c>client_secret</c>, <c>api_key</c>, <c>key</c>, <c>X-Api-Key</c>, <c>sig</c> do; merge <c>keys</c>,
    /// <c>primary_key</c>, proxy <c>bypass</c>, <c>token_url</c>, <c>idempotency_key_header</c> do not. Inside a
    /// <c>headers:</c> map, auth and session headers (<c>X-Auth</c>, <c>X-Session</c>) count too.</summary>
    public static bool IsSecretKey(string key, string? parentKey = null)
    {
        var segments = Segments(key);
        if (segments.Count == 0 || NotASecretSuffixes.Contains(segments[^1]))
        {
            return false;
        }

        var inHeaders = string.Equals(parentKey, "headers", StringComparison.OrdinalIgnoreCase);
        for (var i = 0; i < segments.Count; i++)
        {
            var segment = segments[i];
            if (SecretWords.Contains(segment) || (inHeaders && SecretHeaderWords.Contains(segment)))
            {
                return true;
            }

            // key, api_key, key_json, api_keys: a credential, unless a column qualifier precedes it (primary_key,
            // merge_key) or it is the bare plural (merge keys).
            if (segment is "key" or "keys")
            {
                var qualifier = i > 0 ? segments[i - 1] : null;
                if (qualifier is null ? segment == "key" : !NonSecretKeyQualifiers.Contains(qualifier))
                {
                    return true;
                }
            }
        }

        return string.Concat(segments).Contains("connectionstring", StringComparison.Ordinal);
    }

    /// <summary>The leaning-to-mask form a printer uses: <see cref="IsSecretKey"/> with the header words on, or any
    /// strong credential word inside the key (<c>dbpassword</c>, <c>MY_SAS_TOKEN</c>). Masking too much only hides
    /// context; masking too little prints a secret.</summary>
    public static bool IsSecretKeyForMasking(string key) =>
        IsSecretKey(key, "headers") ||
        StrongSecretWords.Any(w => key.Replace("-", "_", StringComparison.Ordinal).Contains(w, StringComparison.OrdinalIgnoreCase));

    private static readonly string[] StrongSecretWords =
    [
        "password", "passwd", "pwd", "secret", "token", "credential", "sas", "apikey", "api_key", "access_key",
        "account_key", "accountkey", "private_key", "privatekey", "connectionstring", "connection_string",
    ];
}
