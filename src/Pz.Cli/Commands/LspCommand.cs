using System.CommandLine;
using Pz.Lsp;

namespace Pz.Cli.Commands;

/// <summary>`pz lsp`: a Language Server (LSP 3.17, stdio) over the project in the editor's workspace. Stdout carries
/// only protocol frames; the server's own log lines go to stderr, or to the file named by <c>--log</c>.</summary>
internal static class LspCommand
{
    public static Command Create()
    {
        var logOption = new Option<string?>("--log") { Description = "Append the server's log lines to this file instead of stderr" };
        var command = new Command("lsp", "Serve diagnostics, quick fixes, hover and completion to an editor over the Language Server Protocol (stdio)");
        command.Options.Add(logOption);
        command.SetAction((parseResult, ct) => Execute(parseResult.GetValue(logOption), ct));
        return command;
    }

    private static async Task<int> Execute(string? logPath, CancellationToken ct)
    {
        await using var stdin = Console.OpenStandardInput();
        await using var stdout = Console.OpenStandardOutput();
        if (logPath is null)
        {
            return await new LspServer(stdin, stdout, Console.Error).RunAsync(ct).ConfigureAwait(false);
        }

        await using var file = new StreamWriter(logPath, append: true) { AutoFlush = true };
        return await new LspServer(stdin, stdout, file).RunAsync(ct).ConfigureAwait(false);
    }
}
