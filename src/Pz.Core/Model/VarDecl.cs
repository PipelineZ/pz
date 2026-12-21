namespace Pz.Core.Model;

/// <summary>One var of project.yml's <c>vars:</c>. The short form (<c>min_amount: 10</c>) has a null
/// <see cref="Type"/>; the long form declares one:
/// <c>min_amount: { type: integer, default: 10, description: Smallest order, options: [10, 100] }</c>.
/// <see cref="Default"/> is the declared value, already coerced to the type; <see cref="DefaultFromEnv"/> is true when
/// it was written with <c>${...}</c>, so a front end must not show it (it may be a secret, and it is this machine's).
/// <see cref="Value"/> is what the project renders with: the default, or the <c>--vars</c> override.</summary>
public sealed record VarDecl(string Name, string? Type, object? Default, bool DefaultFromEnv)
{
    public string? Description { get; init; }

    public IReadOnlyList<object?> Options { get; init; } = [];

    public object? Value { get; init; }
}

/// <summary>The types a var may declare.</summary>
public static class VarTypes
{
    public const string String = "string";
    public const string Integer = "integer";
    public const string Number = "number";
    public const string Boolean = "boolean";
    public const string Date = "date";

    public static readonly IReadOnlyList<string> All = [String, Integer, Number, Boolean, Date];
}
