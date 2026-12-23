using System.Globalization;
using Pz.Core.Loading;
using Pz.Core.Validation;

namespace Pz.Core.Policy;

/// <summary>Reads <c>policy.yml</c> at the project root. Absent is not an error (the result is null: policy
/// allows everything). Every problem in the file is reported at once, all as <see cref="PzErrorCode.PolicyInvalid"/>.</summary>
public static class PolicyLoader
{
    private static readonly string[] TopKeys = ["version", "strict_env", "environments"];
    private static readonly string[] EnvironmentKeys = ["human", "agent"];
    private static readonly string[] RuleKeys = ["run", "connections", "approval", "hide_columns", "budgets"];
    private static readonly string[] ConnectionKeys = ["read", "write"];
    private static readonly string[] BudgetKeys = ["preview_rows", "max_rows_written", "max_bytes_written"];

    /// <summary>The parsed policy, or null when there is no <c>policy.yml</c> or it has errors (then
    /// <paramref name="errors"/> is not empty).</summary>
    public static PolicyFile? Load(string projectDir, List<PzError> errors)
    {
        var path = Path.Combine(projectDir, PolicyFile.FileName);
        if (!ProjectFiles.Exists(path))
        {
            return null;
        }

        var before = errors.Count;
        Dictionary<string, object?> yaml;
        try
        {
            yaml = YamlMapper.LoadFile(path, PolicyFile.FileName);
        }
        catch (PzConfigException ex)
        {
            errors.Add(ex.Error with { Code = PzErrorCode.PolicyInvalid });
            return null;
        }

        var file = Parse(yaml, errors);
        return errors.Count > before ? null : file;
    }

    private static PolicyFile Parse(Dictionary<string, object?> yaml, List<PzError> errors)
    {
        ProjectLoader.RefuseUnknownKeys(yaml, TopKeys, PzErrorCode.PolicyInvalid, PolicyFile.FileName, "policy.yml: ", errors);
        if (!yaml.TryGetValue("version", out var version) || version is not 1L)
        {
            Add(errors, "policy.yml: 'version' is required and must be 1.", "write `version: 1` as the first key");
        }

        var strict = false;
        if (yaml.TryGetValue("strict_env", out var strictValue) && strictValue is not null)
        {
            if (strictValue is bool b)
            {
                strict = b;
            }
            else
            {
                Add(errors, "policy.yml: 'strict_env' must be true or false.", "write `strict_env: true` or `strict_env: false`");
            }
        }

        var environments = new Dictionary<string, PolicyEnvironment>(StringComparer.Ordinal);
        if (yaml.TryGetValue("environments", out var envValue) && envValue is not null)
        {
            if (envValue is not Dictionary<string, object?> envMap)
            {
                Add(errors, "policy.yml: 'environments' must be a mapping of environment name to rules.",
                    "environments:\n  prod:\n    agent:\n      run: sandbox");
            }
            else
            {
                foreach (var (name, value) in envMap.OrderBy(e => e.Key, StringComparer.Ordinal))
                {
                    environments[name] = ParseEnvironment(name, value, errors);
                }
            }
        }

        return new PolicyFile(strict, environments);
    }

    private static PolicyEnvironment ParseEnvironment(string name, object? value, List<PzError> errors)
    {
        var where = $"policy.yml: environments.{name}";
        if (value is null)
        {
            return new PolicyEnvironment(null, null);
        }

        if (value is not Dictionary<string, object?> map)
        {
            Add(errors, $"{where} must be a mapping with 'human' and/or 'agent' rules.",
                $"{name}:\n    agent:\n      run: sandbox");
            return new PolicyEnvironment(null, null);
        }

        ProjectLoader.RefuseUnknownKeys(map, EnvironmentKeys, PzErrorCode.PolicyInvalid, PolicyFile.FileName, $"{where}: ", errors);
        return new PolicyEnvironment(
            ParseRules($"{where}.human", map.GetValueOrDefault("human"), errors),
            ParseRules($"{where}.agent", map.GetValueOrDefault("agent"), errors));
    }

    private static PolicyRules? ParseRules(string where, object? value, List<PzError> errors)
    {
        if (value is null)
        {
            return null;
        }

        if (value is not Dictionary<string, object?> map)
        {
            Add(errors, $"{where} must be a mapping of rules ({string.Join(", ", RuleKeys)}).", "run: sandbox");
            return null;
        }

        ProjectLoader.RefuseUnknownKeys(map, RuleKeys, PzErrorCode.PolicyInvalid, PolicyFile.FileName, $"{where}: ", errors);

        PolicyRunScope? run = null;
        if (map.TryGetValue("run", out var runValue) && runValue is not null)
        {
            run = (runValue as string) switch
            {
                "none" => PolicyRunScope.None,
                "sandbox" => PolicyRunScope.Sandbox,
                "real" => PolicyRunScope.Real,
                _ => null,
            };
            if (run is null)
            {
                Add(errors, $"{where}.run must be one of none, sandbox, real (got '{runValue}').", "run: sandbox");
            }
        }

        IReadOnlyList<string>? read = null;
        IReadOnlyList<string>? write = null;
        if (map.TryGetValue("connections", out var connValue) && connValue is not null)
        {
            if (connValue is not Dictionary<string, object?> connMap)
            {
                Add(errors, $"{where}.connections must be a mapping with 'read' and/or 'write' glob lists.",
                    "connections: { read: [\"*\"], write: [\"warehouse\"] }");
            }
            else
            {
                ProjectLoader.RefuseUnknownKeys(connMap, ConnectionKeys, PzErrorCode.PolicyInvalid, PolicyFile.FileName,
                    $"{where}.connections: ", errors);
                read = StringList($"{where}.connections.read", connMap.GetValueOrDefault("read"), errors);
                write = StringList($"{where}.connections.write", connMap.GetValueOrDefault("write"), errors);
            }
        }

        var approval = StringList($"{where}.approval", map.GetValueOrDefault("approval"), errors) ?? [];
        foreach (var entry in approval.Where(a => !PolicyFile.ApprovalStrategies.Contains(a, StringComparer.Ordinal)))
        {
            Add(errors,
                $"{where}.approval names '{entry}', which is not a strategy " +
                $"({string.Join(", ", PolicyFile.ApprovalStrategies)}).",
                "use one of the listed strategy names");
        }

        var hide = StringList($"{where}.hide_columns", map.GetValueOrDefault("hide_columns"), errors) ?? [];
        return new PolicyRules(run, read, write, approval, hide, ParseBudgets($"{where}.budgets", map.GetValueOrDefault("budgets"), errors));
    }

    private static PolicyBudgets ParseBudgets(string where, object? value, List<PzError> errors)
    {
        if (value is null)
        {
            return PolicyBudgets.None;
        }

        if (value is not Dictionary<string, object?> map)
        {
            Add(errors, $"{where} must be a mapping ({string.Join(", ", BudgetKeys)}).", "budgets: { max_rows_written: 100000 }");
            return PolicyBudgets.None;
        }

        ProjectLoader.RefuseUnknownKeys(map, BudgetKeys, PzErrorCode.PolicyInvalid, PolicyFile.FileName, $"{where}: ", errors);
        return new PolicyBudgets(
            Size($"{where}.preview_rows", map.GetValueOrDefault("preview_rows"), false, errors),
            Size($"{where}.max_rows_written", map.GetValueOrDefault("max_rows_written"), false, errors),
            Size($"{where}.max_bytes_written", map.GetValueOrDefault("max_bytes_written"), true, errors));
    }

    private static long? Size(string where, object? value, bool allowUnit, List<PzError> errors)
    {
        switch (value)
        {
            case null:
                return null;
            case long n and >= 0:
                return n;
            case string text when allowUnit && TryParseSize(text, out var bytes):
                return bytes;
            default:
                Add(errors,
                    $"{where} must be a non-negative integer{(allowUnit ? " or a size such as 2GiB" : "")} (got '{value}').",
                    allowUnit ? "write 1000000 or 512MiB" : "write a whole number");
                return null;
        }
    }

    /// <summary>An integer, optionally followed by KiB, MiB or GiB.</summary>
    public static bool TryParseSize(string text, out long bytes)
    {
        bytes = 0;
        var trimmed = text.Trim();
        long factor = 1;
        foreach (var (suffix, multiplier) in new[] { ("KiB", 1L << 10), ("MiB", 1L << 20), ("GiB", 1L << 30) })
        {
            if (trimmed.EndsWith(suffix, StringComparison.Ordinal))
            {
                trimmed = trimmed[..^suffix.Length].TrimEnd();
                factor = multiplier;
                break;
            }
        }

        if (!long.TryParse(trimmed, NumberStyles.None, CultureInfo.InvariantCulture, out var n) ||
            n > long.MaxValue / factor)
        {
            return false;
        }

        bytes = n * factor;
        return true;
    }

    private static List<string>? StringList(string where, object? value, List<PzError> errors)
    {
        switch (value)
        {
            case null:
                return null;
            case List<object?> list when list.All(e => e is string { Length: > 0 }):
                return [.. list.Select(e => (string)e!)];
            default:
                Add(errors, $"{where} must be a list of non-empty strings.", "[\"*\"]");
                return null;
        }
    }

    private static void Add(List<PzError> errors, string message, string hint) =>
        errors.Add(new PzError(PzErrorCode.PolicyInvalid, message, PolicyFile.FileName, null, hint));
}
