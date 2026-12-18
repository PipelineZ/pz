using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Core.Loading;

/// <summary>The <c>profile:</c> declarations: one parser for every surface (an entity's <c>read:</c> block, a
/// <c>source()</c> keyword argument, a pipeline sidecar), plus project.yml's own <c>profile:</c> block.</summary>
public static partial class ProjectLoader
{
    private static readonly string[] ProfileKeys = ["mode", "columns", "exclude", "top_k", "top_k_max_distinct", "sample"];
    private static readonly string[] ProfileSettingsKeys = ["default", "timeout", "max_rows"];

    private const string ProfileHint =
        "profile: true  |  profile: full  |  profile: { mode: full, exclude: [notes], top_k: 5, sample: 100000 }";

    /// <summary>A node's <c>profile:</c> value, or null when it declares none. <c>true</c> and <c>basic</c> are the basic
    /// profile, <c>full</c> the full one, <c>false</c> turns profiling off for this node whatever the project
    /// default says.</summary>
    internal static ProfileSpec? ParseProfile(Dictionary<string, object?> yaml, string relativePath,
        List<PzError> errors, string context = "")
    {
        if (!yaml.TryGetValue("profile", out var value) || value is null)
        {
            return null;
        }

        switch (value)
        {
            case bool flag:
                return ProfileSpec.Of(flag ? ProfileMode.Basic : ProfileMode.Off);
            case string text when TryMode(text, out var named):
                return ProfileSpec.Of(named);
            case Dictionary<string, object?> map:
                return ParseProfileMap(map, relativePath, errors, context);
            default:
                errors.Add(ProfileError(relativePath, $"{context}profile: must be true, false, basic, full or a mapping"));
                return null;
        }
    }

    private static bool TryMode(string text, out ProfileMode mode)
    {
        switch (text.ToLowerInvariant())
        {
            case "basic": mode = ProfileMode.Basic; return true;
            case "full": mode = ProfileMode.Full; return true;
            case "off": mode = ProfileMode.Off; return true;
            default: mode = ProfileMode.Off; return false;
        }
    }

    private static ProfileSpec? ParseProfileMap(Dictionary<string, object?> map, string relativePath,
        List<PzError> errors, string context)
    {
        var before = errors.Count;
        RefuseUnknownKeys(map, ProfileKeys, PzErrorCode.ProfileConfigInvalid, relativePath, $"{context}profile: ", errors);

        var mode = ProfileMode.Basic;
        if (map.TryGetValue("mode", out var rawMode) && rawMode is not null)
        {
            if (rawMode is not string modeText || !TryMode(modeText, out mode) || mode == ProfileMode.Off)
            {
                errors.Add(ProfileError(relativePath, $"{context}profile.mode must be basic or full"));
            }
        }

        var columns = ProfileNames(map, "columns", relativePath, errors, context);
        var exclude = ProfileNames(map, "exclude", relativePath, errors, context);
        if (columns is not null && exclude is not null)
        {
            errors.Add(ProfileError(relativePath, $"{context}profile declares both columns and exclude; use one"));
        }

        var topK = ProfileInt(map, "top_k", ProfileSpec.DefaultTopK, 0, ProfileSpec.MaxTopK, relativePath, errors, context);
        var distinct = ProfileInt(map, "top_k_max_distinct", ProfileSpec.DefaultTopKMaxDistinct, 1, 10_000,
            relativePath, errors, context);
        long? sample = null;
        if (map.TryGetValue("sample", out var rawSample) && rawSample is not null)
        {
            if (rawSample is long or int && Convert.ToInt64(rawSample, System.Globalization.CultureInfo.InvariantCulture) is var n and > 0)
            {
                sample = n;
            }
            else
            {
                errors.Add(ProfileError(relativePath, $"{context}profile.sample must be a positive number of rows"));
            }
        }

        return errors.Count > before ? null : new ProfileSpec(mode, columns, exclude, topK, distinct, sample);
    }

    private static IReadOnlyList<string>? ProfileNames(Dictionary<string, object?> map, string key, string relativePath,
        List<PzError> errors, string context)
    {
        if (!map.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        if (value is not List<object?> items || items.Any(i => i is not string { Length: > 0 }))
        {
            errors.Add(ProfileError(relativePath, $"{context}profile.{key} must be a list of column names"));
            return null;
        }

        return items.Select(i => (string)i!).ToList();
    }

    private static int ProfileInt(Dictionary<string, object?> map, string key, int fallback, int min, int max,
        string relativePath, List<PzError> errors, string context)
    {
        if (!map.TryGetValue(key, out var value) || value is null)
        {
            return fallback;
        }

        var parsed = TryGetInt(map, key);
        if (parsed is { } n && n >= min && n <= max)
        {
            return n;
        }

        errors.Add(ProfileError(relativePath, $"{context}profile.{key} must be an integer from {min} to {max}"));
        return fallback;
    }

    private static PzError ProfileError(string relativePath, string message) =>
        new(PzErrorCode.ProfileConfigInvalid, $"{relativePath}: {message}.", relativePath, null, ProfileHint);

    /// <summary>project.yml's <c>profile:</c> block: <c>default</c> (off, basic or full), <c>timeout</c> and
    /// <c>max_rows</c>. <paramref name="disabled"/> is the <c>PZ_PROFILE=off</c> environment switch.</summary>
    private static ProfileSettings ParseProfileSettings(Dictionary<string, object?> yaml, bool disabled,
        string relativePath, List<PzError> errors)
    {
        const string hint = "profile:\n  default: basic\n  timeout: 30s\n  max_rows: 100000000";
        if (!yaml.TryGetValue("profile", out var raw) || raw is null)
        {
            return new ProfileSettings(Disabled: disabled);
        }

        if (raw is not Dictionary<string, object?> map)
        {
            errors.Add(new PzError(PzErrorCode.ProfileConfigInvalid,
                $"{relativePath}: profile: must be a mapping with default, timeout and max_rows.", relativePath, null, hint));
            return new ProfileSettings(Disabled: disabled);
        }

        RefuseUnknownKeys(map, ProfileSettingsKeys, PzErrorCode.ProfileConfigInvalid, relativePath, "profile: ", errors);

        var mode = ProfileMode.Off;
        if (map.TryGetValue("default", out var rawMode) && rawMode is not null
            && (rawMode is not string text || !TryMode(text, out mode)))
        {
            errors.Add(new PzError(PzErrorCode.ProfileConfigInvalid,
                $"{relativePath}: profile.default must be off, basic or full.", relativePath, null, hint));
        }

        TimeSpan? timeout = null;
        if (map.TryGetValue("timeout", out var rawTimeout) && rawTimeout is not null)
        {
            if (rawTimeout is string or long && DurationParser.TryParse(rawTimeout.ToString(), out var parsed)
                && parsed > TimeSpan.Zero)
            {
                timeout = parsed;
            }
            else
            {
                errors.Add(new PzError(PzErrorCode.ProfileConfigInvalid,
                    $"{relativePath}: profile.timeout must be a positive duration like 30s or 2m.", relativePath, null, hint));
            }
        }

        long? maxRows = null;
        if (map.TryGetValue("max_rows", out var rawRows) && rawRows is not null)
        {
            if (rawRows is long rows and > 0)
            {
                maxRows = rows;
            }
            else
            {
                errors.Add(new PzError(PzErrorCode.ProfileConfigInvalid,
                    $"{relativePath}: profile.max_rows must be a positive integer.", relativePath, null, hint));
            }
        }

        return new ProfileSettings(mode, timeout, maxRows, disabled);
    }
}
