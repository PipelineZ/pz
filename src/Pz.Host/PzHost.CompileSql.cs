using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>What <see cref="PzHost.CompileSql"/> renders. <paramref name="Nodes"/> are node names as a user writes
/// them (a canonical name such as <c>raw.orders</c> or <c>orders:not_null(id)</c>, or an internal name); null or empty
/// means every node. <paramref name="Overlay"/> lays unsaved buffers over the project; <paramref name="VarOverrides"/>
/// are <c>--vars</c>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record CompileSqlOptions(
    IReadOnlyList<string>? Nodes = null,
    ProjectOverlay? Overlay = null,
    IReadOnlyDictionary<string, object?>? VarOverrides = null);

/// <summary>The SQL one node will run. <see cref="Kind"/> is the manifest's kind (<c>source_load</c>, <c>pipeline</c>,
/// <c>check</c>, <c>sink_write</c>). <see cref="Sql"/> is null for a source load or sink write, which move data through
/// a connector rather than run a statement of their own; <see cref="Note"/> then says so. <see cref="Verbatim"/> is
/// true when a pipeline's SQL is its own render line for line (so a line here is a line of <see cref="File"/>).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record CompiledNodeSql(
    string Id, string Name, string Label, string Kind, string? File, string? Sql, bool Verbatim, string? Note);

public sealed partial class PzHost
{
    /// <summary>The SQL each requested node will run, without running anything: the project is loaded and compiled
    /// under <see cref="EnvPolicy.Permissive"/>, so an <c>env()</c> or <c>${NAME}</c> renders as the placeholder
    /// <c>pzvar_NAME</c>, never as its value. A pipeline is its rendered SQL (a <c>watermark()</c> shows as
    /// <c>'&lt;watermark connection.entity&gt;'</c>, the value the run reads from state); a check is the statement that
    /// counts its violations against <c>staging.&lt;pipeline&gt;</c>. Writes nothing. An unknown node is PZ0210 with the
    /// nearest name; load and compile errors come back as errors.</summary>
    public HostResult<IReadOnlyList<CompiledNodeSql>> CompileSql(string projectDir, CompileSqlOptions? options = null)
    {
        options ??= new CompileSqlOptions();
        var stage = AnalyzeCompile(projectDir, new AnalyzeOptions(
            Env: EnvPolicy.Permissive, Overlay: options.Overlay, VarOverrides: options.VarOverrides));
        if (stage.Failed is not null)
        {
            return new HostResult<IReadOnlyList<CompiledNodeSql>>(null, stage.Failed.Errors, stage.Failed.Messages, stage.Failed.IsFatal);
        }

        var dag = stage.Dag!;
        var nodes = new List<DagNode>();
        var unknown = new List<PzError>();
        if (options.Nodes is { Count: > 0 } requested)
        {
            foreach (var name in requested)
            {
                if (NodeLabels.Find(dag.Nodes, name) is { } node)
                {
                    if (!nodes.Contains(node))
                    {
                        nodes.Add(node);
                    }
                }
                else
                {
                    var near = NearMiss.Find([.. dag.Nodes.Select(n => n.DisplayName)], name);
                    unknown.Add(new PzError(PzErrorCode.SelectorNoMatch, $"no node named '{name}' in this project.", null, null,
                        near is null ? "pick a node name from `pz ls`" : $"did you mean '{near}'?"));
                }
            }
        }
        else
        {
            nodes.AddRange(dag.TopologicalOrder());
        }

        if (unknown.Count > 0)
        {
            return new HostResult<IReadOnlyList<CompiledNodeSql>>(null, DiagnosticMapper.From(unknown), stage.Messages);
        }

        var pipelines = stage.Anchored!.Pipelines.ToDictionary(p => p.Name, StringComparer.Ordinal);
        IReadOnlyList<CompiledNodeSql> compiled = [.. nodes.Select(n => Describe(n, pipelines))];
        return new HostResult<IReadOnlyList<CompiledNodeSql>>(compiled, [], stage.Messages);
    }

    private static CompiledNodeSql Describe(DagNode node, IReadOnlyDictionary<string, PipelineDef> pipelines)
    {
        string kind = node.Kind switch
        {
            NodeKind.SourceLoad => "source_load",
            NodeKind.Pipeline => "pipeline",
            NodeKind.Check => "check",
            _ => "sink_write",
        };
        switch (node.Definition)
        {
            case PipelineDef pipeline:
                var sql = node.RenderedSql ?? "";
                foreach (var watermark in node.WatermarkSubstitutions)
                {
                    sql = sql.Replace($"'{watermark.Sentinel}'",
                        $"'<watermark {watermark.SourceName}.{watermark.Dataset}>'", StringComparison.Ordinal);
                }

                return new CompiledNodeSql(node.Id.Value, node.Name, node.DisplayName, kind, Relative(pipeline.FilePath), sql,
                    node.SqlIsVerbatimRender, null);
            case CheckNodeDef check:
                return new CompiledNodeSql(node.Id.Value, node.Name, node.DisplayName, kind,
                    pipelines.TryGetValue(check.PipelineName, out var owner) ? Relative(owner.FilePath) : null,
                    Pz.Engine.Checks.CheckExecutor.CountQuery(check), false,
                    "the statement that counts violations; the check fails when it is above zero (row_count: outside min/max)");
            case SourceDatasetDef source:
                return new CompiledNodeSql(node.Id.Value, node.Name, node.DisplayName, kind, Relative(source.Source.FilePath), null,
                    false, $"reads {source.Source.Name}.{source.Dataset.Name} through the {source.Source.Connector} connector into staging.{node.Name}");
            case SinkOutputDef sink:
                return new CompiledNodeSql(node.Id.Value, node.Name, node.DisplayName, kind, Relative(sink.Sink.FilePath), null,
                    false, $"writes staging.{sink.Output.Input} to {sink.Sink.Name}.{sink.Output.Name} through the {sink.Sink.Connector} connector");
            default:
                return new CompiledNodeSql(node.Id.Value, node.Name, node.DisplayName, kind, null, null, false, null);
        }
    }

    private static string? Relative(string? path) => path?.Replace('\\', '/');
}
