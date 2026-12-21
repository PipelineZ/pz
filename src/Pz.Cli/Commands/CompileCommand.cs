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
        var nodesArgument = new Argument<string[]>("node")
        {
            Description = "Print the SQL these nodes will run instead (a canonical name such as raw.orders, or a node name); writes nothing",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var command = new Command("compile",
            "Render pipelines, build the DAG, write .pz/target artifacts; with node names, print the SQL they will run");
        command.Arguments.Add(nodesArgument);
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.Json);
        command.Options.Add(SharedOptions.ShowFixes);
        command.Options.Add(SharedOptions.Overlay);
        command.SetAction(parseResult =>
        {
            var projectDir = parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory();
            var json = parseResult.GetValue(SharedOptions.Json);
            var nodes = parseResult.GetValue(nodesArgument) ?? [];
            return SharedInputHelpers.WithOverlay(parseResult.GetValue(SharedOptions.Overlay), projectDir, json, () =>
                nodes.Length > 0
                    ? ExecuteSql(projectDir, parseResult.GetValue(varsOption), nodes, parseResult.GetValue(SharedOptions.Select),
                        json, parseResult.GetValue(SharedOptions.ShowFixes))
                    : Execute(projectDir, parseResult.GetValue(varsOption), parseResult.GetValue(SharedOptions.Select), json,
                        parseResult.GetValue(SharedOptions.ShowFixes)));
        });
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

            // Unsaved buffers are never written anywhere: an overlay compile checks and reports only.
            if (!session.IsOverlay)
            {
                session.WriteManifest(compiled, nodesToWrite);
            }

            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Compile(nodesToWrite, [.. compile.Notices], dag.Warnings));
                return ExitCodes.Ok;
            }

            Console.WriteLine(session.IsOverlay
                ? $"Compiled {nodesToWrite.Count} nodes (unsaved buffers: nothing written)"
                : $"Compiled {nodesToWrite.Count} nodes -> {Path.Combine(projectDir, ".pz", "target")}");
            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            return SharedInputHelpers.FailLoad(json, ex.Errors);
        }
    }

    /// <summary><c>pz compile &lt;node&gt;...</c>: the SQL each node will run (see <see cref="PzHost.CompileSql"/>),
    /// rendered with every <c>env()</c> as a placeholder. Text: a <c>-- name (kind, file)</c> header, then the SQL or
    /// the note. Writes nothing.</summary>
    internal static int ExecuteSql(string projectDir, string? varsJson, IReadOnlyList<string> nodes, string? select,
        bool json, bool showFixes)
    {
        if (!string.IsNullOrWhiteSpace(select))
        {
            return SharedInputHelpers.FailLoad(json, [new PzError(PzErrorCode.SelectionConflict,
                "pz compile takes node names or --select, not both.", null, null,
                "name the nodes whose SQL to print, or drop them to compile the selection")]);
        }

        try
        {
            var result = new PzHost().CompileSql(projectDir, new CompileSqlOptions(nodes,
                VarOverrides: SharedInputHelpers.ParseVars(varsJson)));
            if (!result.Ok)
            {
                return SharedInputHelpers.FailLoad(json, result.Errors, showFixes);
            }

            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.CompileSql(result.Value!,
                    [.. result.Messages.Where(m => m.Kind == HostMessageKind.Notice).Select(m => m.Text)]));
                return ExitCodes.Ok;
            }

            var first = true;
            foreach (var node in result.Value!)
            {
                if (!first)
                {
                    Console.WriteLine();
                }

                first = false;
                Console.WriteLine($"-- {node.Label} ({node.Kind}{(node.File is null ? "" : ", " + node.File)})");
                Console.WriteLine(node.Sql ?? $"-- {node.Note}");
            }

            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            return SharedInputHelpers.FailLoad(json, ex.Errors);
        }
    }
}
