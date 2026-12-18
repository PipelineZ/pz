using System.CommandLine;
using Pz.Host;
using Pz.Mcp;

namespace Pz.Cli.Commands;

/// <summary>`pz fmt [paths]`: puts connections.yml and the pipeline sidecars into the house key order and moves the
/// constant options of source()/sink() calls into connections.yml. Writes in place; `--check` writes nothing, prints the
/// diff and exits 1 when something would change (the CI form). The edits are text edits over the original files, so
/// comments and untouched lines are kept, and a result that would compile to a different project is never written.</summary>
internal static class FmtCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var pathsArgument = new Argument<string[]>("paths")
        {
            Description = "Files or directories to format (default: the whole project)",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var check = new Option<bool>("--check") { Description = "Write nothing; print the diff and exit 1 if any file would change" };
        var diff = new Option<bool>("--diff") { Description = "Print the unified diff of every change (also when writing)" };
        var explain = new Option<bool>("--explain") { Description = "Say what was moved and what was left alone, and why" };
        var force = new Option<bool>("--force")
        {
            Description = "Format a project that does not compile: key order only, no moves, no equivalence check",
        };
        var command = new Command("fmt",
            "Format connections.yml and sidecars into the house key order, and move constant source()/sink() " +
            "options into connections.yml. Comments and layout are kept.");
        command.Arguments.Add(pathsArgument);
        command.Options.Add(projectOption);
        command.Options.Add(check);
        command.Options.Add(diff);
        command.Options.Add(explain);
        command.Options.Add(force);
        command.Options.Add(SharedOptions.Json);
        command.SetAction(parseResult => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(pathsArgument) ?? [],
            parseResult.GetValue(check),
            parseResult.GetValue(diff),
            parseResult.GetValue(explain),
            parseResult.GetValue(force),
            parseResult.GetValue(SharedOptions.Json)));
        return command;
    }

    internal static int Execute(
        string projectDir, string[] paths, bool check, bool diff, bool explain, bool force, bool json)
    {
        var cwd = Directory.GetCurrentDirectory();
        var host = new PzHost();
        var result = host.Fmt(projectDir, new FmtOptions(
            [.. paths.Select(p => Path.GetFullPath(p, cwd))], force));
        if (!result.Ok)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors([.. result.Errors]));
            }
            else
            {
                SharedInputHelpers.WriteErrors(result.Errors);
            }

            return ExitCodes.ConfigError;
        }

        var report = result.Value!;
        var applied = false;
        if (!check && !report.Clean)
        {
            var written = host.ApplyFmt(projectDir, report);
            if (!written.Applied)
            {
                if (json)
                {
                    SharedInputHelpers.WriteJson(CliJson.Errors([written.Error!]));
                }
                else
                {
                    SharedInputHelpers.WriteErrors([written.Error!]);
                }

                return ExitCodes.ConfigError;
            }

            applied = true;
        }

        if (json)
        {
            SharedInputHelpers.WriteJson(CliJson.Fmt(report, applied, [.. result.Notices], result.Warnings));
        }
        else
        {
            Print(report, applied, check, diff, explain);
        }

        return check && !report.Clean ? ExitCodes.NodeFailures : ExitCodes.Ok;
    }

    private static void Print(FmtReport report, bool applied, bool check, bool diff, bool explain)
    {
        if (check || diff)
        {
            foreach (var change in report.Changes)
            {
                Console.Out.Write(change.Diff);
            }
        }

        if (explain)
        {
            foreach (var line in report.Moved)
            {
                Console.WriteLine($"moved: {line}");
            }

            foreach (var line in report.Kept)
            {
                Console.WriteLine(line);
            }
        }

        if (report.Clean)
        {
            Console.WriteLine("already formatted");
        }
        else if (check)
        {
            Console.WriteLine($"{report.Changes.Count} file(s) would be reformatted: " +
                string.Join(", ", report.Changes.Select(c => c.File)));
        }
        else if (applied)
        {
            Console.WriteLine($"formatted {report.Changes.Count} file(s): " + string.Join(", ", report.Changes.Select(c => c.File)));
        }
    }
}
