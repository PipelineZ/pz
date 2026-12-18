using System.Text.RegularExpressions;
using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Execution;

namespace Pz.Host;

/// <summary>`--compare`: the row count of each real sink next to the sandbox's. It reads the real target through the
/// sink connection's own source side, as one <c>count(*)</c> over a native scan, and nothing else: a connector with no
/// native read of the entity is <c>unreadable</c>, and a scan whose setup would attach a database read-write is
/// <c>refused</c>, so a comparison can neither write the real target nor create a missing one. The delta is the
/// sandbox count minus the real count, so it also reflects the slice.</summary>
internal static partial class SandboxCompare
{
    internal static async Task<ChangeCompare> RunAsync(ChangeReportInputs input, CancellationToken ct)
    {
        var results = input.Results.ToDictionary(r => r.Id);
        var sinks = new List<ChangeCompareSink>();
        foreach (var node in input.RealDag.Nodes.Where(n => n.Definition is SinkOutputDef)
                     .OrderBy(n => ((SinkOutputDef)n.Definition).Sink.Name, StringComparer.Ordinal)
                     .ThenBy(n => ((SinkOutputDef)n.Definition).Output.Name, StringComparer.Ordinal))
        {
            var def = (SinkOutputDef)node.Definition;
            var sandboxRows = results.TryGetValue(node.Id, out var result) && result.Status == NodeStatus.Success
                ? result.RowsMoved
                : 0;
            var (status, realRows, note) = await CountAsync(input, def, ct).ConfigureAwait(false);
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

        return new ChangeCompare { Sinks = sinks };
    }

    private static async Task<(string Status, long? Rows, string? Note)> CountAsync(
        ChangeReportInputs input, SinkOutputDef def, CancellationToken ct)
    {
        if (!input.Registry.TryGetSource(def.Sink.Connector, out var connector))
        {
            return ("unreadable", null, $"connector '{def.Sink.Connector}' has no read side");
        }

        try
        {
            await using var source = await connector.OpenAsync(input.Registry.ConfigFor(def.Sink), ct)
                .ConfigureAwait(false);
            var spec = new DatasetSpec(def.Sink.Name, def.Output.Name, def.Output.Options);
            if (!source.TryGetNativeScan(spec, out var scan))
            {
                return ("unreadable", null, "the connector has no native read of this entity");
            }

            if (scan.SetupStatements.Any(s => AttachWithoutReadOnly().IsMatch(s)))
            {
                return ("refused", null, "reading it would attach the real database read-write");
            }

            foreach (var statement in scan.SetupStatements)
            {
                await input.Duck.ExecuteAsync(statement, ct).ConfigureAwait(false);
            }

            var rows = await input.Duck.ScalarAsync<long>($"select count(*) from {scan.SqlFragment}", ct)
                .ConfigureAwait(false);
            return ("ok", rows, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ("unreadable", null, MessageRedaction.Redact(ex));
        }
    }

    [GeneratedRegex(@"^\s*attach\b(?!.*\bread_only\b)", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex AttachWithoutReadOnly();
}
