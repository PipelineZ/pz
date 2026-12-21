using System.Globalization;
using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Core.Loading;

/// <summary>project.yml's <c>vars:</c> with types. A var is typed when its value is a mapping whose <c>type</c> is one
/// of <see cref="VarTypes.All"/> and whose keys are only <c>type</c>, <c>default</c>, <c>description</c> and
/// <c>options</c>; any other value (a mapping included) is a plain var, as before. A typed var needs a
/// <c>default</c>. Defaults and <c>--vars</c> overrides are coerced to the type (a string that spells the value is
/// accepted, since environment values and form fields are text) and checked against <c>options</c>; what does not fit
/// is PZ0138.</summary>
public static class TypedVars
{
    private static readonly HashSet<string> LongFormKeys = new(StringComparer.Ordinal) { "type", "default", "description", "options" };

    /// <summary>The permissive analysis environment renders every variable as <c>pzvar_NAME</c>: a default read from
    /// it is a placeholder, not a value, and is not type-checked.</summary>
    private const string PlaceholderPrefix = "pzvar_";

    public static (IReadOnlyList<VarDecl> Decls, Dictionary<string, object?> Values) Resolve(
        IReadOnlyDictionary<string, object?> declared, IReadOnlySet<string> envDerived,
        IReadOnlyDictionary<string, object?>? overrides, List<PzError> errors)
    {
        ArgumentNullException.ThrowIfNull(declared);
        ArgumentNullException.ThrowIfNull(errors);
        var decls = new List<VarDecl>();
        var values = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (name, raw) in declared)
        {
            var fromEnv = envDerived.Contains(name);
            if (!IsLongForm(raw, out var spec))
            {
                decls.Add(new VarDecl(name, null, raw, fromEnv) { Value = raw });
                values[name] = raw;
                continue;
            }

            var type = (string)spec["type"]!;
            // options and description are written to the manifest as they are: they may not read the environment.
            foreach (var field in new[] { "options", "description" })
            {
                if (envDerived.Contains(EnvField(name, field)))
                {
                    errors.Add(Error($"var '{name}': {field} cannot read the environment (${{...}}): options and description are written to the manifest.",
                        $"write {field} as plain text; only default may read the environment"));
                }
            }

            IReadOnlyList<object?> options = [];
            if (spec.TryGetValue("options", out var optionsRaw) && optionsRaw is not null)
            {
                if (optionsRaw is List<object?> list && list.Count > 0)
                {
                    var coerced = new List<object?>();
                    foreach (var option in list)
                    {
                        if (fromEnv && option is string placeholder && placeholder.Contains(PlaceholderPrefix, StringComparison.Ordinal))
                        {
                            coerced.Add(option);
                        }
                        else if (TryCoerce(option, type, out var value))
                        {
                            coerced.Add(value);
                        }
                        else
                        {
                            errors.Add(Error(fromEnv || SecretKeys.IsSecretKeyForMasking(name)
                                ? $"var '{name}': one of its options is not a {type}."
                                : $"var '{name}': option '{option}' is not a {type}.", $"options: [{Example(type)}]"));
                        }
                    }

                    options = coerced;
                }
                else
                {
                    errors.Add(Error($"var '{name}': 'options' must be a non-empty list of {type} values.", $"options: [{Example(type)}]"));
                }
            }

            var description = spec.TryGetValue("description", out var d) ? d?.ToString() : null;
            object? defaultValue = null;
            if (!spec.TryGetValue("default", out var defaultRaw) || defaultRaw is null)
            {
                errors.Add(Error($"var '{name}': a typed var needs a default.", $"{name}:\n    type: {type}\n    default: {Example(type)}"));
            }
            else if (fromEnv && defaultRaw is string text && text.Contains(PlaceholderPrefix, StringComparison.Ordinal))
            {
                defaultValue = defaultRaw;
            }
            else if (!TryCoerce(defaultRaw, type, out defaultValue))
            {
                errors.Add(Error(fromEnv
                    ? $"var '{name}': its default, read from the environment, is not a {type}."
                    : SecretKeys.IsSecretKeyForMasking(name) ? $"var '{name}': its default is not a {type}."
                    : $"var '{name}': default '{defaultRaw}' is not a {type}.", $"default: {Example(type)}"));
            }
            else if (fromEnv && options.Count > 0 && !options.Contains(defaultValue))
            {
                errors.Add(Error($"var '{name}': its default is not one of its declared options (values read from the environment are not shown).",
                    "make the default one of the options"));
            }
            else if (!fromEnv && options.Count > 0 && !options.Contains(defaultValue))
            {
                errors.Add(Error(SecretKeys.IsSecretKeyForMasking(name) ? $"var '{name}': its default is not one of its options."
                    : $"var '{name}': default '{defaultRaw}' is not one of its options.", "make the default one of the options"));
            }

            decls.Add(new VarDecl(name, type, defaultValue, fromEnv) { Description = description, Options = options, Value = defaultValue });
            values[name] = defaultValue;
        }

        foreach (var (name, raw) in overrides ?? new Dictionary<string, object?>())
        {
            var index = decls.FindIndex(v => v.Name == name);
            if (index < 0 || decls[index].Type is not { } type)
            {
                values[name] = raw;
                continue;
            }

            var decl = decls[index];
            if (!TryCoerce(raw, type, out var value))
            {
                errors.Add(new PzError(PzErrorCode.VarTypeInvalid, Shown(decl, name)
                        ? $"--vars: '{name}' must be a {type} (got '{raw}')."
                        : $"--vars: '{name}' must be a {type}.",
                    null, null, $"pass {name} as a {type}, e.g. {{\"{name}\": {Example(type)}}}"));
                continue;
            }

            if (decl.Options.Count > 0 && !decl.Options.Contains(value))
            {
                errors.Add(new PzError(PzErrorCode.VarTypeInvalid, Shown(decl, name)
                        ? $"--vars: '{name}' must be one of {string.Join(", ", decl.Options)} (got '{raw}')."
                        : $"--vars: '{name}' must be one of its declared options.", null, null,
                    $"pick one of the options declared for {name} in project.yml"));
                continue;
            }

            decls[index] = decl with { Value = value };
            values[name] = value;
        }

        return (decls, values);
    }

    /// <summary>The key that records that field <paramref name="field"/> of var <paramref name="name"/> was
    /// interpolated from the environment.</summary>
    public static string EnvField(string name, string field) => $"{name}\u0000{field}";

    /// <summary>Whether a var's values may appear in a message: never for one read from the environment or with a
    /// credential-looking name.</summary>
    public static bool Shown(VarDecl decl, string name) => !decl.FromEnv && !SecretKeys.IsSecretKeyForMasking(name);

    private static bool IsLongForm(object? raw, out Dictionary<string, object?> spec)
    {
        spec = raw as Dictionary<string, object?> ?? [];
        return raw is Dictionary<string, object?> map
            && map.TryGetValue("type", out var type) && type is string t && VarTypes.All.Contains(t)
            && map.Keys.All(LongFormKeys.Contains);
    }

    /// <summary>The value as the type, accepting a string that spells it.</summary>
    public static bool TryCoerce(object? raw, string type, out object? value)
    {
        value = null;
        switch (type)
        {
            case VarTypes.String:
                if (raw is string or long or int or double or bool)
                {
                    value = Convert.ToString(raw, CultureInfo.InvariantCulture);
                    return true;
                }

                return false;
            case VarTypes.Integer:
                switch (raw)
                {
                    case long l: value = l; return true;
                    case int i: value = (long)i; return true;
                    case double dd when dd == Math.Floor(dd) && Math.Abs(dd) < 9e15: value = (long)dd; return true;
                    case string s when long.TryParse(s.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed):
                        value = parsed; return true;
                    default: return false;
                }

            case VarTypes.Number:
                switch (raw)
                {
                    case long l: value = l; return true;
                    case int i: value = (long)i; return true;
                    case double dd when double.IsFinite(dd): value = dd; return true;
                    case string s when long.TryParse(s.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var asLong):
                        value = asLong; return true;
                    case string s when double.TryParse(s.Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out var asDouble)
                        && double.IsFinite(asDouble):
                        value = asDouble; return true;
                    default: return false;
                }

            case VarTypes.Boolean:
                switch (raw)
                {
                    case bool b: value = b; return true;
                    case string s when bool.TryParse(s.Trim(), out var parsed): value = parsed; return true;
                    default: return false;
                }

            case VarTypes.Date:
                switch (raw)
                {
                    case DateTime dt: value = dt.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture); return true;
                    case DateOnly d0: value = d0.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture); return true;
                    case string s when DateOnly.TryParseExact(s.Trim(), "yyyy-MM-dd", CultureInfo.InvariantCulture,
                        DateTimeStyles.None, out var parsed):
                        value = parsed.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture); return true;
                    default: return false;
                }

            default:
                return false;
        }
    }

    private static string Example(string type) => type switch
    {
        VarTypes.Integer => "10",
        VarTypes.Number => "0.5",
        VarTypes.Boolean => "true",
        VarTypes.Date => "2026-01-31",
        _ => "text",
    };

    private static PzError Error(string message, string hint) =>
        new(PzErrorCode.VarTypeInvalid, $"project.yml: {message}", "project.yml", null, hint);
}
