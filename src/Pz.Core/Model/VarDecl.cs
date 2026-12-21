namespace Pz.Core.Model;

/// <summary>One var of project.yml's <c>vars:</c>. The short form (<c>min_amount: 10</c>) has a null
/// <see cref="Type"/>; the long form declares one:
/// <c>min_amount: { type: integer, default: 10, description: Smallest order, options: [10, 100] }</c>.
/// <see cref="Default"/> is the declared value, already coerced to the type. <see cref="FromEnv"/> is true when any
/// part of the declaration (default, options, description) was written with <c>${...}</c>: its values are this
/// machine's and may be secrets, so nothing of it but the name and type is ever shown or written.
/// <see cref="Value"/> is what the project renders with: the default, or the <c>--vars</c> override.</summary>
public sealed record VarDecl(string Name, string? Type, object? Default, bool FromEnv)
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
