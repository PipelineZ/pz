using System.CommandLine;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Mcp;

namespace Pz.Cli.Commands;

/// <summary>`pz ls`: compiles the project and prints one row per node in topological order, honoring
/// `--select` selection-exact (same semantics as `pz compile`). Read-only: no `.pz/target` artifacts
/// are written.</summary>
internal static class LsCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var command = new Command("ls", "List every node in the compiled DAG, in topological order");
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.Json);
        command.SetAction(parseResult => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(SharedOptions.Select),
            parseResult.GetValue(SharedOptions.Json)));
        return command;
    }

    internal static int Execute(string projectDir, string? varsJson, string? select = null, bool json = false)
    {
        try
        {
            var notices = json ? new List<string>() : null;
            var (_, dag) = SharedInputHelpers.LoadAndCompile(projectDir, varsJson, notices);

            IEnumerable<DagNode> rows = dag.TopologicalOrder();
            if (!string.IsNullOrWhiteSpace(select))
            {
                var selected = Selector.Apply(dag, select);
                rows = dag.TopologicalOrder().Where(n => selected.Contains(n.Id));
            }

            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Ls([.. rows], notices!, dag.Warnings));
                return ExitCodes.Ok;
            }

            Console.WriteLine($"{"kind",-10} {"name",-40} {"tags"}");
            foreach (var node in rows)
            {
                Console.WriteLine($"{KindName(node.Kind),-10} {node.Name,-40} {FormatTags(node)}");
            }

            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors(ex.Errors));
                return ExitCodes.ConfigError;
            }

            SharedInputHelpers.WriteErrors(ex.Errors);
            return ExitCodes.ConfigError;
        }
    }

    // Mirrors ManifestWriter.KindName (internal to Pz.Core, not visible across assemblies) so the
    // on-screen `kind` column uses the exact same names as manifest.json.
    private static string KindName(NodeKind kind) => kind switch
    {
        NodeKind.SourceLoad => "source_load",
        NodeKind.Pipeline => "pipeline",
        NodeKind.Check => "check",
        NodeKind.SinkWrite => "sink_write",
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, "unknown node kind"),
    };

    private static string FormatTags(DagNode node) =>
        node.Definition is PipelineDef pipeline && pipeline.Tags.Count > 0
            ? string.Join(",", pipeline.Tags)
            : "-";
}
