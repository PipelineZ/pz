using System.CommandLine;
using System.CommandLine.Invocation;
using Pz.Cli.Commands;
using Pz.Cli.Rendering;
using Pz.Core.Validation;

namespace Pz.Cli;

public static class CliApp
{
    public static RootCommand Build()
    {
        var root = new RootCommand(
            "pz: a lightweight, developer-first batch data pipeline engine for SQL-based ETL/ELT, "
            + "powered by DuckDB, that can run anywhere without requiring a data platform");

        root.Subcommands.Add(InitCommand.Create());
        root.Subcommands.Add(CompileCommand.Create());
        root.Subcommands.Add(RunCommand.Create());
        root.Subcommands.Add(PlanCommand.Create());
        root.Subcommands.Add(RestoreCommand.Create());
        root.Subcommands.Add(ValidateCommand.Create());
        root.Subcommands.Add(FmtCommand.Create());
        root.Subcommands.Add(TestCommand.Create());
        root.Subcommands.Add(RetryCommand.Create());
        root.Subcommands.Add(LsCommand.Create());
        root.Subcommands.Add(RunsCommand.Create());
        root.Subcommands.Add(ExplainCommand.Create());
        root.Subcommands.Add(LineageCommand.Create());
        root.Subcommands.Add(DocsCommand.Create());
        root.Subcommands.Add(PreviewCommand.Create());
        root.Subcommands.Add(StagingCommand.Create());
        root.Subcommands.Add(ProfileCommand.Create());
        root.Subcommands.Add(ConnectorsCommand.Create());
        root.Subcommands.Add(ConnectorTestCommand.Create());
        root.Subcommands.Add(CdcCommand.Create());
        root.Subcommands.Add(CleanCommand.Create());
        root.Subcommands.Add(ApproveCommand.Create());
        root.Subcommands.Add(StateCommand.Create());
        root.Subcommands.Add(SchemaCommand.Create());
        root.Subcommands.Add(McpCommand.Create());
        root.Subcommands.Add(ServeCommand.Create());
        root.Subcommands.Add(MetadataCommand.Create());
        root.Subcommands.Add(LspCommand.Create());
        root.Subcommands.Add(CompletionCommand.Create());
        CliHelp.Install(root);

        return root;
    }

    /// <summary>The process entry point's whole body. Every verb handles the failures it anticipates;
    /// this is the net under them, so an exception nobody anticipated still ends as a coded fatal
    /// (exit 3) naming a next step rather than a raw stack trace.</summary>
    public static int Run(string[] args) =>
        Run(Build(), args, Console.Error, Environment.GetEnvironmentVariable);

    internal static int Run(RootCommand root, string[] args, TextWriter stderr, Func<string, string?> getEnv)
    {
        try
        {
            // System.CommandLine's own handler would print the stack and return 1, which the exit-code
            // contract reserves for node failures. Its own termination handling is switched off too:
            // left on, it answers SIGINT/SIGTERM by cancelling the verb's token and then force-exiting
            // two seconds later, whatever the verb is doing — which cuts a run off between a sink's
            // commit and the watermark that records it, leaves run_results.json at "running", and
            // orphans connector processes. A run owns its stop signals instead (StopSignals), and winds
            // down for as long as that takes.
            var parseResult = root.Parse(args);
            var config = new InvocationConfiguration
            {
                EnableDefaultExceptionHandler = false,
                ProcessTerminationTimeout = null,
            };

            // A usage error -- an unrecognized command/option, a missing or extra argument, a flag-shaped name -- is
            // a config problem the caller can fix, not a node failure: System.CommandLine's own ParseErrorAction
            // hardcodes exit 1, the code this contract reserves for "one or more nodes failed", and prints the whole
            // help page. Every verb reports it the same way instead (PZ0618, exit 2). --help/--version resolve to
            // their own actions and are unaffected.
            DiagnosticConsole.Use(DiagnosticSettings(parseResult));
            var usage = UsageErrors.Find(parseResult);
            if (usage.Count > 0)
            {
                SharedInputHelpers.WriteErrors(usage);
                return ExitCodes.ConfigError;
            }

            return parseResult.Invoke(config);
        }
        catch (Exception ex)
        {
            stderr.WriteLine(
                $"error {PzErrorCode.UnexpectedEngineFailure}: internal error ({ex.GetType().Name}: {ex.Message}); "
                + "this is a bug in pz, not in your project; please report it at "
                + "https://github.com/PipelineZ/pz/issues, re-running with PZ_DEBUG=1 to include the stack trace");
            if (getEnv("PZ_DEBUG") is { Length: > 0 } debug && debug != "0")
            {
                stderr.WriteLine(ex.ToString());
            }

            return ExitCodes.Fatal;
        }
    }

    /// <summary>How this invocation renders diagnostics: frames are read from the verb's <c>--project</c> (else the
    /// current directory), and <c>--log-format json</c> means a machine reads stderr line by line, so every
    /// diagnostic stays on one line.</summary>
    internal static DiagnosticConsole.Settings DiagnosticSettings(ParseResult parseResult)
    {
        // The raw token, never a converted value: this runs before UsageErrors, on a parse that may have failed
        // (`pz validate --project`), where converting a value throws.
        string? Value(string name) =>
            parseResult.CommandResult.Command.Options.FirstOrDefault(o => o.Name == name) is { } option &&
            parseResult.GetResult(option) is { Tokens: [var first, ..] }
                ? first.Value
                : null;

        return new DiagnosticConsole.Settings(
            Value("--project"),
            string.Equals(Value("--log-format"), "json", StringComparison.OrdinalIgnoreCase));
    }
}
