using System.CommandLine;
using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Host;
using Pz.Mcp;

namespace Pz.Cli.Commands;

/// <summary>`pz lineage &lt;node&gt;[.&lt;column&gt;]`: which upstream columns a node's (or a column's) values are
/// computed from, and which downstream columns depend on it. Names are as written in the project: a pipeline's
/// name, or <c>connection.entity</c> for a source or sink. Default is upstream for a node, both ways for a column.
/// Opaque entries (a construct the analysis does not classify) are marked <c>?</c> with their reason: they are a
/// flagged superset, not a failure. Read-only: no run, no connector I/O, nothing written.</summary>
internal static class LineageCommand
{
    public static Command Create()
    {
        var target = new Argument<string>("node")
        {
            Description = "A node (pipeline name, or connection.entity for a source or sink), optionally followed by .column",
        };
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var upstream = new Option<bool>("--upstream") { Description = "Only what the node (or column) is computed from" };
        var downstream = new Option<bool>("--downstream") { Description = "Only what is computed from the node (or column)" };
        var depth = new Option<int?>("--depth") { Description = "Follow at most this many hops (default: all)" };
        var command = new Command("lineage",
            "Show column-level lineage: where a node's columns come from and what depends on them (read-only)");
        command.Arguments.Add(target);
        command.Options.Add(projectOption);
        command.Options.Add(upstream);
        command.Options.Add(downstream);
        command.Options.Add(depth);
        command.Options.Add(SharedOptions.Json);
        command.SetAction(async (parseResult, ct) => await ExecuteAsync(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(target)!,
            parseResult.GetValue(upstream),
            parseResult.GetValue(downstream),
            parseResult.GetValue(depth),
            parseResult.GetValue(SharedOptions.Json),
            ct).ConfigureAwait(false));
        return command;
    }

    internal static async Task<int> ExecuteAsync(
        string projectDir, string reference, bool upstream, bool downstream, int? depth, bool json, CancellationToken ct)
    {
        if (upstream && downstream)
        {
            return SharedInputHelpers.FailLoad(json, [new PzError(PzErrorCode.LineageArgumentInvalid,
                "--upstream and --downstream cannot be combined", null, null,
                "pass one of them, or neither for the default direction")]);
        }

        var direction = upstream ? LineageDirection.Upstream : downstream ? LineageDirection.Downstream : (LineageDirection?)null;
        var answer = await new PzHost().LineageAsync(projectDir, new LineageQuery(reference, direction, depth), ct)
            .ConfigureAwait(false);

        if (json)
        {
            SharedInputHelpers.WriteJson(CliJson.Lineage(answer));
            return answer.Ok ? ExitCodes.Ok : ExitCodes.ConfigError;
        }

        foreach (var notice in answer.Notices)
        {
            Console.Error.WriteLine($"note: {notice}");
        }

        if (answer.Value is not { } value || !answer.Ok)
        {
            SharedInputHelpers.WriteErrors(answer.Errors);
            return ExitCodes.ConfigError;
        }

        Render(value, direction, depth ?? int.MaxValue);
        return ExitCodes.Ok;
    }

    private static void Render(LineageAnswer answer, LineageDirection? requested, int depth)
    {
        var manifest = answer.Manifest;
        var names = manifest.Nodes.ToDictionary(n => n.Id, LineageGraph.DisplayName, StringComparer.Ordinal);
        var start = answer.Column is null ? names[answer.Node.Id] : $"{names[answer.Node.Id]}.{answer.Column}";
        var effective = requested ?? (answer.Column is null ? LineageDirection.Upstream : LineageDirection.Both);

        Console.WriteLine($"{start}  ({answer.Node.Kind})");
        if (effective is LineageDirection.Upstream or LineageDirection.Both)
        {
            var up = LineageGraph.Walk(manifest, answer.Node, answer.Column, LineageDirection.Upstream, depth);
            WriteSection("upstream", up.Edges, names, upstream: true);
        }

        if (effective is LineageDirection.Downstream or LineageDirection.Both)
        {
            var down = LineageGraph.Walk(manifest, answer.Node, answer.Column, LineageDirection.Downstream, depth);
            WriteSection("downstream", down.Edges, names, upstream: false);
        }
    }

    /// <summary>One line per target (upstream) or per source (downstream), indented by hop, in walk order:
    /// <c>orders.total &lt;- [derived] stg_orders.amount, stg_orders.tax</c>.</summary>
    private static void WriteSection(
        string title, IReadOnlyList<LineageEdge> edges, Dictionary<string, string> names, bool upstream)
    {
        Console.WriteLine($"{title}:");
        if (edges.Count == 0)
        {
            Console.WriteLine("  (none)");
            return;
        }

        string Name(string node, string? column) =>
            (names.TryGetValue(node, out var n) ? n : node) + (column is null ? "" : "." + column);

        var groups = edges
            .GroupBy(e => upstream
                ? (Name(e.ToNode, e.ToColumn), e.Role, e.Class, e.OpaqueReason, e.Via, e.Depth)
                : (Name(e.FromNode, e.FromColumn), e.Role, e.Class, e.OpaqueReason, e.Via, e.Depth))
            .ToList();
        foreach (var group in groups)
        {
            var key = group.Key;
            var others = string.Join(", ", group.Select(e => upstream
                ? Name(e.FromNode, e.FromColumn)
                : Name(e.ToNode, e.ToColumn)).Distinct(StringComparer.Ordinal));
            var tag = key.Role == LineageRoles.Output
                ? key.Class == LineageClasses.Opaque ? $"opaque: {key.OpaqueReason}" : key.Via is null ? key.Class : $"{key.Class} via {key.Via}"
                : key.Role;
            var mark = key.Class == LineageClasses.Opaque ? "? " : "";
            var indent = new string(' ', 2 * key.Depth);
            Console.WriteLine(upstream
                ? $"{indent}{mark}{key.Item1} <- [{tag}] {others}"
                : $"{indent}{mark}{key.Item1} -> [{tag}] {others}");
        }
    }
}
