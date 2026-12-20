using Pz.Host;
using System.CommandLine;
using Pz.Core.Validation;
using Pz.Mcp;

namespace Pz.Cli.Commands;

/// <summary>`pz explain &lt;code&gt;`: what an error code means and how to fix it, from the offline catalog
/// (no project, no network). `--all` lists every code; `--json` prints the `pz_explain` envelope.</summary>
internal static class ExplainCommand
{
    public static Command Create()
    {
        var codeArgument = new Argument<string?>("code")
        {
            Description = "An error code: PZ0214, pz0214 or 0214",
            Arity = ArgumentArity.ZeroOrOne,
        };
        var allOption = new Option<bool>("--all") { Description = "List every error code" };
        var command = new Command("explain", "Explain an error code: its cause, fix, whether a retry helps, and its docs page (offline)");
        command.Arguments.Add(codeArgument);
        command.Options.Add(allOption);
        command.Options.Add(SharedOptions.Json);
        command.SetAction(parseResult => Execute(
            parseResult.GetValue(codeArgument),
            parseResult.GetValue(allOption),
            parseResult.GetValue(SharedOptions.Json)));
        return command;
    }

    internal static int Execute(string? code, bool all, bool json)
    {
        if (!all && string.IsNullOrWhiteSpace(code))
        {
            var missing = new PzError(PzErrorCode.ExplainCodeUnknown, "no error code given.", null, null,
                "pass a code (pz explain PZ0214) or --all to list every code");
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors([missing]));
            }
            else
            {
                SharedInputHelpers.WriteErrors([missing]);
            }

            return ExitCodes.ConfigError;
        }

        if (json)
        {
            SharedInputHelpers.WriteJson(CliJson.Explain(all ? null : code, out var knownJson));
            return knownJson ? ExitCodes.Ok : ExitCodes.ConfigError;
        }

        if (all)
        {
            foreach (var entry in PzHost.Explain(null, all: true).Entries)
            {
                Console.WriteLine($"{entry.Code}  {entry.Area,-12} {entry.Name}");
            }

            return ExitCodes.Ok;
        }

        var explained = PzHost.Explain(code, all: false);
        if (explained.Error is { } unknown)
        {
            SharedInputHelpers.WriteErrors([unknown]);
            return ExitCodes.ConfigError;
        }

        var found = explained.Entries[0];
        Console.WriteLine($"{found.Code}  {found.Name}  ({found.Area})");
        Console.WriteLine();
        Console.WriteLine(found.Description);
        Console.WriteLine();
        Console.WriteLine($"fix: {found.Fix}");
        Console.WriteLine($"retryable: {RetryableText(found.Retryable)}");
        Console.WriteLine($"docs: {found.DocsUrl}");
        return ExitCodes.Ok;
    }

    /// <summary>The retryable verdict in words.</summary>
    internal static string RetryableText(string retryable) => retryable switch
    {
        "yes" => "yes (running again with no change can succeed)",
        "depends" => "depends (a failed run's diagnostic says whether this failure is transient)",
        _ => "no (change something first)",
    };
}
