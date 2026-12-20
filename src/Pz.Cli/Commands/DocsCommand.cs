using Pz.Core.Validation;
using System.CommandLine;
using System.Globalization;
using Pz.Host;

namespace Pz.Cli.Commands;

/// <summary>`pz docs`: writes the project's documentation as a markdown catalog (an index, one page per node and
/// connection, and a lineage diagram as a mermaid block), from the descriptions, owners and column notes the project
/// declares. The default output, <c>.pz/docs</c>, is generated and not committed; <c>--out docs/catalog</c> is for a
/// catalog kept in the repository. Re-running over the same project rewrites identical bytes. With
/// <c>--check-coverage</c> nothing is written: it reports how much of the project is documented and exits 2 under
/// <c>--min</c> percent (default 100), for CI or an agent loop. Read-only apart from the output directory: no run,
/// no connector I/O, no secret needed.</summary>
internal static class DocsCommand
{
    private const string DefaultOut = ".pz/docs";

    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var outOption = new Option<string?>("--out") { Description = $"Output directory (default: {DefaultOut} under the project)" };
        var runs = new Option<bool>("--runs") { Description = "Add the latest run's row counts to each node page" };
        var check = new Option<bool>("--check-coverage")
        {
            Description = "Write nothing; report documentation coverage and exit 2 when under --min",
        };
        var min = new Option<double>("--min")
        {
            Description = "With --check-coverage: the percentage of nodes and of columns that must have a description (default: 100)",
            DefaultValueFactory = _ => 100,
        };
        var command = new Command("docs",
            "Write the project's documentation catalog as markdown, or check how much of it is documented");
        command.Options.Add(projectOption);
        command.Options.Add(outOption);
        command.Options.Add(runs);
        command.Options.Add(check);
        command.Options.Add(min);
        command.SetAction(async (parseResult, ct) => await ExecuteAsync(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(outOption),
            parseResult.GetValue(runs),
            parseResult.GetValue(check),
            parseResult.GetValue(min),
            ct).ConfigureAwait(false));
        return command;
    }

    internal static async Task<int> ExecuteAsync(
        string projectDir, string? outDir, bool includeRuns, bool checkCoverage, double min, CancellationToken ct)
    {
        if (min is < 0 or > 100)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --min is a percentage, 0 to 100");
            return ExitCodes.ConfigError;
        }

        var pz = new PzHost();
        var result = await pz.DocsAsync(projectDir, includeRuns, ct).ConfigureAwait(false);
        foreach (var message in result.Messages.Where(m => m.Kind == HostMessageKind.Notice))
        {
            Console.Error.WriteLine($"note: {message.Text}");
        }

        if (result.Value is not { } catalog || !result.Ok)
        {
            return SharedInputHelpers.FailLoad(false, result.Errors);
        }

        var coverage = catalog.Coverage;
        if (checkCoverage)
        {
            Console.WriteLine($"nodes: {coverage.NodesDocumented}/{coverage.Nodes} documented ({coverage.NodePercent.ToString("0.#", CultureInfo.InvariantCulture)}%)");
            Console.WriteLine($"columns: {coverage.ColumnsDocumented}/{coverage.Columns} documented ({coverage.ColumnPercent.ToString("0.#", CultureInfo.InvariantCulture)}%)");
            if (pz.CheckDocsCoverage(coverage, min) is { } under)
            {
                SharedInputHelpers.WriteErrors([under]);
                return ExitCodes.ConfigError;
            }

            return ExitCodes.Ok;
        }

        var target = outDir is null ? Path.Combine(projectDir, DefaultOut) : Path.GetFullPath(outDir);
        Write(target, catalog);
        Console.WriteLine($"wrote {catalog.Files.Count} files to {target}");
        return ExitCodes.Ok;
    }

    /// <summary>Writes every file with LF line endings, replaces only what changed, and removes pages of nodes and
    /// connections the project no longer has (the <c>nodes</c> and <c>connections</c> directories hold nothing
    /// else this command did not write).</summary>
    private static void Write(string target, DocsOutput catalog)
    {
        foreach (var file in catalog.Files)
        {
            var path = Path.Combine(target, file.Path.Replace('/', Path.DirectorySeparatorChar));
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            var bytes = new System.Text.UTF8Encoding(false).GetBytes(file.Content);
            if (!File.Exists(path) || !File.ReadAllBytes(path).AsSpan().SequenceEqual(bytes))
            {
                File.WriteAllBytes(path, bytes);
            }
        }

        var written = catalog.Files.Select(f => Path.GetFullPath(
            Path.Combine(target, f.Path.Replace('/', Path.DirectorySeparatorChar)))).ToHashSet(StringComparer.Ordinal);
        foreach (var directory in new[] { "nodes", "connections" })
        {
            var dir = Path.Combine(target, directory);
            if (!Directory.Exists(dir))
            {
                continue;
            }

            foreach (var stale in Directory.EnumerateFiles(dir, "*.md").Where(f => !written.Contains(Path.GetFullPath(f))))
            {
                File.Delete(stale);
            }
        }
    }
}
