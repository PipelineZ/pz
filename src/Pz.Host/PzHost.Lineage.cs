using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>What <see cref="PzHost.LineageAsync"/> is asked. <paramref name="Reference"/> is a node, or a node and
/// a column, as written: <c>orders</c>, <c>crm.orders</c>, <c>orders.total</c>. A null
/// <paramref name="Direction"/> means upstream for a node and both ways for a column; a null
/// <paramref name="Depth"/> means as far as the graph goes.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record LineageQuery(string Reference, LineageDirection? Direction = null, int? Depth = null);

/// <summary>The resolved start of a lineage question, the whole analysed manifest it was asked of, and the edges
/// reached from it.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record LineageAnswer(Manifest Manifest, ManifestNode Node, string? Column, LineageSlice Slice);

public sealed partial class PzHost
{
    /// <summary>Column lineage for one node or column of the project: analyses it with bound output schemas (so
    /// <see cref="AnalyzeAsync"/>'s rules apply: no run, no connector I/O, project.yml's <c>extensions:</c> loaded)
    /// and walks <see cref="LineageGraph"/> from the named start. An unknown node is PZ0630 and an unknown column
    /// PZ0631, each with the nearest known name; a bad depth is PZ0632. A pipeline that could not be analysed, or
    /// whose SQL does not bind, is a notice, not a failure: opaque is data.</summary>
    public async Task<HostResult<LineageAnswer>> LineageAsync(
        string projectDir, LineageQuery query, CancellationToken ct = default)
    {
        if (query.Depth is < 1)
        {
            return new HostResult<LineageAnswer>(null,
                [DiagnosticMapper.From(new PzError(PzErrorCode.LineageArgumentInvalid, $"depth {query.Depth} is not a hop count", null, null,
                    "pass a depth of 1 or more, or leave it out for the whole graph"))], []);
        }

        var analyzed = await AnalyzeAsync(projectDir, new AnalyzeOptions(BindSchemas: true), ct).ConfigureAwait(false);
        if (analyzed.Value is not { } manifest)
        {
            return new HostResult<LineageAnswer>(null, analyzed.Errors, analyzed.Messages, analyzed.IsFatal);
        }

        // SQL errors of single pipelines leave the rest of the manifest complete; say so and carry on.
        var messages = analyzed.Messages
            .Concat(analyzed.Errors.Select(e => new HostMessage(HostMessageKind.Notice, $"{e.Code}: {e.Message}")))
            .ToList();

        var resolved = LineageGraph.Resolve(manifest, query.Reference);
        if (resolved is null)
        {
            var names = manifest.Nodes.Select(LineageGraph.DisplayName).Concat(manifest.Nodes.Select(n => n.Name))
                .Distinct(StringComparer.Ordinal).ToList();
            return new HostResult<LineageAnswer>(null,
                [DiagnosticMapper.From(new PzError(PzErrorCode.LineageNodeUnknown, $"no node '{query.Reference}' in the project", null, null,
                    NearMiss.Find(names, query.Reference) is { } near
                        ? $"did you mean '{near}'?"
                        : "run `pz ls` for the node names; name a source or sink as connection.entity"))], messages);
        }

        var (node, column, known) = resolved.Value;
        var columns = LineageGraph.ColumnNames(node);
        if (!known && columns.Count > 0)
        {
            return new HostResult<LineageAnswer>(null,
                [DiagnosticMapper.From(new PzError(PzErrorCode.LineageColumnUnknown,
                    $"'{LineageGraph.DisplayName(node)}' has no column '{column}' (it has: {string.Join(", ", columns)})",
                    node.File, null,
                    NearMiss.Find(columns, column!) is { } near ? $"did you mean '{near}'?" : "pick one of the listed columns"))],
                messages);
        }

        var direction = query.Direction ?? (column is null ? LineageDirection.Upstream : LineageDirection.Both);
        var slice = LineageGraph.Walk(manifest, node, column, direction, query.Depth ?? int.MaxValue);
        return new HostResult<LineageAnswer>(new LineageAnswer(manifest, node, column, slice), [], messages);
    }
}
