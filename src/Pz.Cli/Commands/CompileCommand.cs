using System.CommandLine;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.Host;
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
        command.Options.Add(SharedOptions.ShowFixes);
        command.SetAction(parseResult => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            parseResult.GetValue(SharedOptions.Select),
            parseResult.GetValue(SharedOptions.Json),
            parseResult.GetValue(SharedOptions.ShowFixes)));
        return command;
    }

    internal static int Execute(string projectDir, string? varsJson, string? select = null, bool json = false,
        bool showFixes = false)
    {
        try
        {
            var opened = new PzHost().Open(projectDir, new OpenOptions(
                SharedInputHelpers.ParseVars(varsJson), OnMessage: json ? null : SharedInputHelpers.PrintNotice));
            if (!opened.Ok)
            {
                return SharedInputHelpers.FailLoad(json, opened.Errors, showFixes);
            }

            var session = opened.Value!;
            var compile = session.Compile();
            if (!compile.Ok)
            {
                return SharedInputHelpers.FailLoad(json, compile.Errors, showFixes);
            }

            var compiled = compile.Value!;
            var dag = compiled.Dag;
            var nodesToWrite = dag.Nodes;
            if (!string.IsNullOrWhiteSpace(select))
            {
                var selected = Selector.Apply(dag, select);
                nodesToWrite = [.. dag.Nodes.Where(n => selected.Contains(n.Id))];
            }

            session.WriteManifest(compiled, nodesToWrite);
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Compile(nodesToWrite, [.. compile.Notices], dag.Warnings));
                return ExitCodes.Ok;
            }

            Console.WriteLine($"Compiled {nodesToWrite.Count} nodes -> {Path.Combine(projectDir, ".pz", "target")}");
            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            return SharedInputHelpers.FailLoad(json, ex.Errors);
        }
    }
}
