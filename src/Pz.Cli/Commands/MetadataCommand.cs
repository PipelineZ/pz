using System.CommandLine;
using Pz.Host;

namespace Pz.Cli.Commands;

/// <summary>`pz metadata`: writes the <c>metadata.json</c> of a finished run (the <c>run_metadata</c> contract schema):
/// per node the output schema, profile, lineage, description and owner, the analysis diagnostics and, for a sandbox
/// run, its change report. It holds no cell of data, so it is what a tool keeps (or uploads) after a run's staged data
/// is gone. Read-only apart from <c>--out</c>: no run, no connector I/O, no secret needed. Without <c>--out</c> the
/// bytes go to stdout.</summary>
internal static class MetadataCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var runOption = new Option<string?>("--run") { Description = "The run id, a sandbox run included (default: the latest run)" };
        var outOption = new Option<string?>("--out") { Description = "Write the document to this file instead of stdout" };
        var command = new Command("metadata", "Write a finished run's metadata.json: schemas, profiles, lineage and diagnostics, no data");
        command.Options.Add(projectOption);
        command.Options.Add(runOption);
        command.Options.Add(outOption);
        command.SetAction(async (parseResult, ct) => await ExecuteAsync(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(runOption), parseResult.GetValue(outOption), ct).ConfigureAwait(false));
        return command;
    }

    internal static async Task<int> ExecuteAsync(string projectDir, string? runId, string? outPath, CancellationToken ct)
    {
        var result = await new PzHost().RunMetadataAsync(projectDir, runId, ct).ConfigureAwait(false);
        foreach (var message in result.Messages.Where(m => m.Kind == HostMessageKind.Notice))
        {
            Console.Error.WriteLine($"note: {message.Text}");
        }

        if (result.Value is not { } bytes || !result.Ok)
        {
            return SharedInputHelpers.FailLoad(false, result.Errors);
        }

        if (outPath is null)
        {
            await using var stdout = Console.OpenStandardOutput();
            await stdout.WriteAsync(bytes, ct).ConfigureAwait(false);
        }
        else
        {
            await File.WriteAllBytesAsync(outPath, bytes, ct).ConfigureAwait(false);
            Console.Error.WriteLine($"wrote {outPath}");
        }

        return ExitCodes.Ok;
    }
}
