using System.CommandLine;
using System.CommandLine.Invocation;
using System.CommandLine.Parsing;
using Pz.Core.Validation;

namespace Pz.Cli;

/// <summary>One code and one format for a wrong command line, whatever the verb: <c>error PZ0618: ...</c> with a hint
/// naming the verb's <c>--help</c>, exit 2, and no help dump. A flag-shaped positional (<c>pz run --bogus</c>, where
/// the verb takes names) counts as an unrecognized option here, before any verb's own rules about names run.</summary>
internal static class UsageErrors
{
    /// <summary>The usage errors of <paramref name="parse"/>, empty when the command line is well formed or resolves
    /// to something other than its verb (help, the version, a directive such as the completion script's
    /// <c>[suggest]</c>).</summary>
    public static IReadOnlyList<PzError> Find(ParseResult parse)
    {
        if (parse.Action is not ParseErrorAction && parse.Action != parse.CommandResult.Command.Action)
        {
            return [];
        }

        var verb = VerbPath(parse.CommandResult);
        var hint = parse.CommandResult.Command is RootCommand
            ? "run `pz --help` for the list of commands"
            : $"run `{verb} --help` for its arguments and options";
        var errors = new List<PzError>();
        var reported = new HashSet<string>(StringComparer.Ordinal);

        foreach (var token in parse.UnmatchedTokens)
        {
            if (reported.Add(token))
            {
                errors.Add(Unmatched(parse.CommandResult, verb, token, hint));
            }
        }

        // Tokens after `--` are values by the caller's own say-so; a flag-shaped token before it is still an option.
        var afterDoubleDash = new HashSet<Token>(
            parse.Tokens.SkipWhile(t => t.Type != TokenType.DoubleDash).Skip(1), ReferenceEqualityComparer.Instance);
        foreach (var token in parse.CommandResult.Children.OfType<ArgumentResult>().SelectMany(a => a.Tokens))
        {
            if (!afterDoubleDash.Contains(token) && IsFlagShaped(token.Value) && reported.Add(token.Value))
            {
                errors.Add(Usage($"unrecognized option '{token.Value}' for {verb}.", hint));
            }
        }

        // Classified by the symbol each error is about, not by the parser's (localizable) wording.
        foreach (var error in parse.Errors)
        {
            if (reported.Any(t => error.Message.Contains($"'{t}'", StringComparison.Ordinal)))
            {
                continue;
            }

            switch (error.SymbolResult)
            {
                case CommandResult { Command: { Action: null, Subcommands.Count: > 0 } command }:
                    // A mistyped subcommand was already reported, with its did-you-mean.
                    if (reported.Count == 0)
                    {
                        var names = command.Subcommands.Where(c => !c.Hidden).Select(c => c.Name);
                        errors.Add(Usage($"{verb} needs a command: {string.Join(", ", names)}.", hint));
                    }

                    continue;

                case ArgumentResult { Tokens.Count: 0, Argument: { Arity.MinimumNumberOfValues: > 0 } argument }:
                    errors.Add(Usage($"{verb} needs <{argument.Name}>.", hint));
                    continue;

                case OptionResult { Tokens.Count: 0, Option: { Arity.MinimumNumberOfValues: > 0 } option }:
                    errors.Add(Usage($"{option.Name} needs a value.", hint));
                    continue;
            }

            errors.Add(Usage(Sentence(error.Message), hint));
        }

        return errors;
    }

    /// <summary>A value that reads as an option: a leading dash, and not a negative number.</summary>
    internal static bool IsFlagShaped(string value) =>
        value.Length > 1 && value[0] == '-' &&
        !double.TryParse(value, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out _);

    /// <summary><c>pz</c>, <c>pz run</c>, <c>pz state set</c>: the verb as a person types it.</summary>
    internal static string VerbPath(CommandResult command)
    {
        var names = new List<string>();
        for (SymbolResult? at = command; at is not null; at = at.Parent)
        {
            if (at is CommandResult c && c.Command is not RootCommand)
            {
                names.Insert(0, c.Command.Name);
            }
        }

        return names.Count == 0 ? "pz" : "pz " + string.Join(' ', names);
    }

    private static PzError Unmatched(CommandResult command, string verb, string token, string hint)
    {
        if (IsFlagShaped(token))
        {
            return Usage($"unrecognized option '{token}' for {verb}.", hint);
        }

        var subcommands = command.Command.Subcommands.Where(c => !c.Hidden).Select(c => c.Name).ToList();
        if (subcommands.Count > 0)
        {
            var near = NearMiss.Find(subcommands, token);
            return Usage($"'{token}' is not a {verb} command.",
                near is null ? hint : $"did you mean `{verb} {near}`? {hint}");
        }

        return Usage($"unexpected argument '{token}' for {verb}.", hint);
    }

    /// <summary>A parser message as a pz message: one line, starting lower case, ending with one period.</summary>
    private static string Sentence(string message)
    {
        var line = string.Join(' ', message.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries));
        if (line.Length > 1 && char.IsUpper(line[0]) && char.IsLower(line[1]))
        {
            line = char.ToLowerInvariant(line[0]) + line[1..];
        }

        return line.EndsWith('.') ? line : line + ".";
    }

    private static PzError Usage(string message, string hint) => new(PzErrorCode.UsageInvalid, message, null, null, hint);
}
