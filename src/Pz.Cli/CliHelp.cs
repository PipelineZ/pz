using System.CommandLine;
using System.CommandLine.Help;
using System.CommandLine.Invocation;
using System.Text;

namespace Pz.Cli;

/// <summary>`pz --help` (and a bare `pz`): the verbs grouped under headings, one short line each. A verb's own
/// `pz &lt;verb&gt; --help` keeps System.CommandLine's full page with every option.</summary>
internal static class CliHelp
{
    /// <summary>Every top-level verb, in the group and order the root help lists it, with its one-line summary.
    /// A test pins that this covers every subcommand exactly once.</summary>
    internal static readonly (string Heading, (string Verb, string Summary)[] Verbs)[] Groups =
    [
        ("Start", [
            ("init", "Create a project from a built-in template"),
        ]),
        ("Author", [
            ("validate", "Check config and SQL without running anything; --fix applies safe fixes"),
            ("fmt", "Format connections.yml and sidecars into one canonical layout"),
            ("compile", "Render pipelines and build the DAG into .pz/target"),
            ("explain", "Explain an error code, offline"),
        ]),
        ("Run", [
            ("run", "Run a flow: load sources, run pipelines and checks, write sinks"),
            ("test", "Run the data checks without writing any sink"),
            ("retry", "Re-run the failed and skipped nodes of the last run"),
            ("plan", "Show how each node would run, and why"),
            ("approve", "Record that you reviewed a plan, so an agent may run it"),
        ]),
        ("Inspect", [
            ("ls", "List the project's nodes in run order"),
            ("runs", "List past runs, newest first"),
            ("preview", "Show sample rows of a source or pipeline"),
            ("lineage", "Show where a node's columns come from and what uses them"),
            ("docs", "Write or check the project's documentation catalog"),
            ("staging", "Query a finished run's staging database"),
            ("profile", "Show a node's data profile from a run"),
            ("metadata", "Write a finished run's metadata.json (schemas, no data)"),
        ]),
        ("State and CDC", [
            ("state", "Inspect and repair watermark state"),
            ("schema", "Inspect and accept schema drift"),
            ("cdc", "Inspect and tear down change-capture state"),
            ("clean", "Reclaim disk from old runs"),
        ]),
        ("Connectors", [
            ("connectors", "List connectors and what each can do"),
            ("connector", "Tools for authors of out-of-process connectors"),
            ("restore", "Restore declared connector packages and write pz.lock.json"),
        ]),
        ("Agents and editors", [
            ("mcp", "Serve the project to AI agents over MCP (stdio)"),
            ("serve", "Serve MCP as a long-lived server (stdio or HTTP)"),
            ("lsp", "Serve diagnostics and completion to an editor (LSP)"),
            ("completion", "Print a shell completion script"),
        ]),
    ];

    /// <summary>Puts the grouped page in front of the root's help option; a subcommand's help is unchanged.</summary>
    public static void Install(RootCommand root)
    {
        var help = root.Options.OfType<HelpOption>().Single();
        help.Action = new GroupedHelpAction(root, help.Action);
        root.SetAction(_ =>
        {
            Console.Out.Write(Render(root));
            return ExitCodes.ConfigError;
        });
    }

    internal static string Render(RootCommand root)
    {
        var byName = root.Subcommands.ToDictionary(c => c.Name, StringComparer.Ordinal);
        var rows = Groups.SelectMany(g => g.Verbs).Select(v => Usage(byName[v.Verb])).ToList();
        var width = rows.Max(r => r.Length) + 2;
        var sb = new StringBuilder();
        sb.Append("pz: SQL pipelines on DuckDB, run anywhere without a data platform\n\n");
        sb.Append("Usage:\n  pz <command> [options]\n");
        foreach (var (heading, verbs) in Groups)
        {
            sb.Append('\n').Append(heading).Append(":\n");
            foreach (var (verb, summary) in verbs)
            {
                sb.Append("  ").Append(Usage(byName[verb]).PadRight(width)).Append(summary).Append('\n');
            }
        }

        sb.Append("\nOptions:\n");
        sb.Append("  -h, --help".PadRight(width + 2)).Append("Show help; `pz <command> --help` lists a command's options\n");
        sb.Append("  --version".PadRight(width + 2)).Append("Show the version\n");
        sb.Append("\nCommon tasks:\n");
        sb.Append("  pz init demo --template sample   pz validate   pz run --all   pz preview <node>   pz retry\n");
        sb.Append("\nDocs: https://pipelinez.dev\n");
        return sb.ToString();
    }

    /// <summary><c>run [names]</c>, <c>preview &lt;node&gt;</c>: a verb and its positional arguments.</summary>
    private static string Usage(Command command)
    {
        var sb = new StringBuilder(command.Name);
        foreach (var argument in command.Arguments.Where(a => !a.Hidden))
        {
            var name = argument.Name;
            sb.Append(' ').Append(argument.Arity.MinimumNumberOfValues > 0 ? $"<{name}>" : $"[{name}]");
        }

        return sb.ToString();
    }

    /// <summary>The root's help prints the grouped page; any other command's help is System.CommandLine's own.</summary>
    internal sealed class GroupedHelpAction(RootCommand root, CommandLineAction? inner) : SynchronousCommandLineAction
    {
        /// <summary>As System.CommandLine's own help action: asking for help is never a parse error.</summary>
        public override bool ClearsParseErrors => true;

        public override int Invoke(ParseResult parseResult)
        {
            if (parseResult.CommandResult.Command is RootCommand)
            {
                Console.Out.Write(Render(root));
                return ExitCodes.Ok;
            }

            return inner is SynchronousCommandLineAction sync ? sync.Invoke(parseResult) : ExitCodes.Ok;
        }
    }
}
