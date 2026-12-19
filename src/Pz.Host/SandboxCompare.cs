using System.Text.RegularExpressions;
using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Host;

/// <summary>`--compare`: the row count and columns of each real sink next to the sandbox's. It reads the real target through the
/// sink connection's own source side, as one <c>count(*)</c> and one <c>describe</c> over a native scan, and nothing else: a connector with no
/// native read of the entity is <c>unreadable</c>, and a scan whose setup would attach a database read-write is
/// <c>refused</c>, so a comparison can neither write the real target nor create a missing one. The delta is the
/// sandbox count minus the real count, so it also reflects the slice.</summary>
/// <summary>The compare section, and the real targets' columns by <see cref="SinkSchemaStore.Key"/> (only the
/// readable ones).</summary>
internal sealed record CompareOutcome(
    ChangeCompare Compare, IReadOnlyDictionary<string, IReadOnlyList<(string Name, string Type)>> RealColumns);

internal static partial class SandboxCompare
{
    internal static async Task<CompareOutcome> RunAsync(ChangeReportInputs input, CancellationToken ct)
    {
        var results = input.Results.ToDictionary(r => r.Id);
        var sinks = new List<ChangeCompareSink>();
        var columns = new Dictionary<string, IReadOnlyList<(string Name, string Type)>>(StringComparer.Ordinal);
        foreach (var node in input.RealDag.Nodes.Where(n => n.Definition is SinkOutputDef)
                     .OrderBy(n => ((SinkOutputDef)n.Definition).Sink.Name, StringComparer.Ordinal)
                     .ThenBy(n => ((SinkOutputDef)n.Definition).Output.Name, StringComparer.Ordinal))
        {
            var def = (SinkOutputDef)node.Definition;
            var sandboxRows = results.TryGetValue(node.Id, out var result) && result.Status == NodeStatus.Success
                ? result.RowsMoved
                : 0;
            var (status, realRows, realColumns, note) = await ReadAsync(input, def, ct).ConfigureAwait(false);
            if (realColumns is { Count: > 0 })
            {
                columns[SinkSchemaStore.Key(def.Sink.Name, def.Output.Name)] = realColumns;
            }

            sinks.Add(new ChangeCompareSink
            {
                Output = def.Output.Name,
                Status = status,
                RealRows = realRows,
                SandboxRows = sandboxRows,
                RowCountDelta = realRows is { } real ? sandboxRows - real : null,
                Note = note,
            });
        }

        return new CompareOutcome(new ChangeCompare { Sinks = sinks }, columns);
    }

    private static async Task<(string Status, long? Rows, IReadOnlyList<(string Name, string Type)>? Columns, string? Note)> ReadAsync(
        ChangeReportInputs input, SinkOutputDef def, CancellationToken ct)
    {
        if (!input.Registry.TryGetSource(def.Sink.Connector, out var connector))
        {
            return ("unreadable", null, null, $"connector '{def.Sink.Connector}' has no read side");
        }

        try
        {
            await using var source = await connector.OpenAsync(input.Registry.ConfigFor(def.Sink), ct)
                .ConfigureAwait(false);
            var spec = new DatasetSpec(def.Sink.Name, def.Output.Name, await ReadOptionsAsync(input, def, ct).ConfigureAwait(false));
            if (!source.TryGetNativeScan(spec, out var scan))
            {
                return ("unreadable", null, null, "the connector has no native read of this entity");
            }

            if (scan.SetupStatements.Any(s => AttachWithoutReadOnly().IsMatch(s)))
            {
                return ("refused", null, null, "reading it would attach the real database read-write");
            }

            foreach (var statement in scan.SetupStatements)
            {
                await input.Duck.ExecuteAsync(statement, ct).ConfigureAwait(false);
            }

            var rows = await input.Duck.ScalarAsync<long>($"select count(*) from {scan.SqlFragment}", ct)
                .ConfigureAwait(false);
            var columns = await DescribeAsync(input.Duck, scan.SqlFragment, ct).ConfigureAwait(false);
            return ("ok", rows, columns, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ("unreadable", null, null, MessageRedaction.Redact(ex));
        }
    }

    /// <summary>The options the source side reads the target with. A file sink writes where its own write location
    /// says (a directory named for the entity, or its <c>path:</c>), which is not where a source of the same
    /// name reads, so the sink's native copy names the file it commits and the read follows it: that exact
    /// file for a replace, every file of the sink's format beside it for an append. Planning a copy is
    /// side-effect-free, and only its final path is used; a sink with no file target reads as declared.</summary>
    private static async Task<IReadOnlyDictionary<string, object?>> ReadOptionsAsync(
        ChangeReportInputs input, SinkOutputDef def, CancellationToken ct)
    {
        if (!input.Registry.TryGetSink(def.Sink.Connector, out var connector))
        {
            return def.Output.Options;
        }

        try
        {
            await using var sink = await connector.OpenAsync(input.Registry.ConfigFor(def.Sink), ct).ConfigureAwait(false);
            var output = new OutputSpec(def.Sink.Name, def.Output.Name, def.Output.Mode, "", def.Output.Options)
            {
                Keys = def.Output.Keys,
            };
            if (!sink.TryGetNativeCopy(output, out var copy) ||
                copy.Finalizations.OfType<FileMove>().FirstOrDefault() is not { } move)
            {
                return def.Output.Options;
            }

            var path = string.Equals(def.Output.Mode, "append", StringComparison.OrdinalIgnoreCase)
                ? Path.Combine(Path.GetDirectoryName(move.FinalPath)!, "*" + Path.GetExtension(move.FinalPath))
                : move.FinalPath;
            return new Dictionary<string, object?>(def.Output.Options) { ["path"] = path };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return def.Output.Options;
        }
    }

    /// <summary>The real target's columns as DuckDB types them; a failure is no columns, never a failed compare (the
    /// row count above already stands).</summary>
    private static async Task<IReadOnlyList<(string Name, string Type)>> DescribeAsync(
        IDuckSession duck, string fragment, CancellationToken ct)
    {
        try
        {
            return await StagedColumns.DescribeAsync(duck, fragment, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return [];
        }
    }

    [GeneratedRegex(@"^\s*attach\b(?!.*\bread_only\b)", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex AttachWithoutReadOnly();
}
