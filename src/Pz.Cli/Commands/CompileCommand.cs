using System.CommandLine;
using Pz.Core.Artifacts;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Mcp;

namespace Pz.Cli.Commands;

internal static class CompileCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var command = new Command("compile", "Render pipelines, build the DAG, write .pz/target artifacts");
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
            var (project, dag) = SharedInputHelpers.LoadAndCompile(projectDir, varsJson, notices);

            var nodesToWrite = dag.Nodes;
            if (!string.IsNullOrWhiteSpace(select))
            {
                var selected = Selector.Apply(dag, select);
                nodesToWrite = [.. dag.Nodes.Where(n => selected.Contains(n.Id))];
            }

            var targetDir = Path.Combine(projectDir, ".pz", "target");
            ManifestWriter.Write(dag, nodesToWrite, project, targetDir);
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Compile(nodesToWrite, notices!, dag.Warnings));
                return ExitCodes.Ok;
            }

            Console.WriteLine($"Compiled {nodesToWrite.Count} nodes -> {targetDir}");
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
}
