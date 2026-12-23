using Pz.Core.Model;

namespace Pz.Core.Dag;

public enum NodeKind { SourceLoad, Pipeline, Check, SinkWrite }

/// <summary>SQL-declared incremental: snapshot of all watermark() substitutions within a pipeline's
/// rendered SQL. Each entry records the sentinel that was emitted, the source/dataset it resolved to, and the
/// cursor column's DuckDB type for replacement at execution time. Substitution text itself (literals containing
/// the sentinel) is run-varying and never included in artifacts or NodeId hashes — it survives only in this
/// Definition list, consumed by PipelineExecutor at execution time to rewrite the sentinel out of the query
/// before execution.</summary>
public sealed record WatermarkSubstitution(string Sentinel, string SourceName, string Dataset, string? CursorType);

public sealed record DagNode(NodeId Id, NodeKind Kind, string Name, IReadOnlyList<NodeId> DependsOn,
    string? RenderedSql, object Definition)
{
    public IReadOnlyList<WatermarkSubstitution> WatermarkSubstitutions { get; init; } = [];

    /// <summary>For a Pipeline node: its <see cref="RenderedSql"/> is the pipeline's own render, line for line (the
    /// leading <c>INSERT INTO {{ sink() }}</c> stripped and the end trimmed), so a line DuckDB reports maps back onto
    /// the file. False when pz rewrote it (a <c>watermark()</c> comparison, inlined ephemerals). Not part of the
    /// NodeId.</summary>
    public bool SqlIsVerbatimRender { get; init; }

    /// <summary>The node's canonical name: what the author wrote, and what every verb that takes a node accepts
    /// next to <see cref="Name"/>. A source load is <c>&lt;connection&gt;.&lt;entity&gt;</c>, a pipeline its name, a
    /// sink write <c>&lt;connection&gt;.&lt;entity&gt;</c>, a check <c>&lt;pipeline&gt;:&lt;type&gt;(&lt;columns&gt;)</c> (a
    /// <c>custom_sql</c> check <c>&lt;pipeline&gt;:&lt;name&gt;</c>). Null means "same as <see cref="Name"/>". Not part
    /// of the NodeId: renaming how a node is shown invalidates no retry reuse and no watermark.</summary>
    public string? Label { get; init; }

    /// <summary><see cref="Label"/>, or <see cref="Name"/> when no label was set.</summary>
    public string DisplayName => Label ?? Name;
}

/// <summary>Definition for SourceLoad. <see cref="Hints"/> is what the dataset's single reading
/// pipeline lets pz ask the connector for; null when nothing is pushable, or
/// when no SQL parser is wired. It feeds the NodeId: a different projection is a different extraction,
/// and the staged table's shape depends on it, so retry must not reuse a staged table whose columns no
/// longer match.</summary>
public sealed record SourceDatasetDef(ConnectionDef Source, DatasetDef Dataset, ReadHintPlan? Hints = null);

/// <summary>Definition for SinkWrite. <see cref="Output"/>'s <c>Input</c> is always populated with the
/// feeding pipeline's name: the output is bound by that pipeline's leading <c>INSERT INTO</c>, so
/// DagCompiler synthesizes the value for every downstream consumer (the executor's staging-relation
/// lookup, the canonical NodeId hash) that expects it populated.
/// <see cref="IsInlineBound"/> is the one place the binding form survives, for
/// <c>ManifestWriter</c>'s compiled-artifact binding header.
///
/// <see cref="CdcDeleteOrigin"/> is stamped by DagCompiler's cdc pairing-matrix pass iff
/// <c>Output.OnDelete</c> is <c>delete</c>/<c>soft</c> AND delete-key routing is valid (the SinkWrite's
/// upstream closure has exactly one SourceLoad and it is the cdc one); it is read at execution time to
/// route deletes. Set via `with` AFTER the node's NodeId is already computed from the plain canonical
/// string (sink/output/input/mode/schema/options/keys — see DagCompiler stage 10), so it is derived
/// presentation state that never feeds the hash.</summary>
public sealed record SinkOutputDef(ConnectionDef Sink, OutputDef Output, bool IsInlineBound = false)
{
    public CdcOrigin? CdcDeleteOrigin { get; init; }

    /// <summary>The column whose newest value in what the sink writes is its data's "as of" (see
    /// <see cref="EventTimeColumn"/>), or null when none is declared or inferred. Not part of any NodeId.</summary>
    public EventTimeColumn? EventTime { get; init; }
}

/// <summary>A sink's event-time column and how it was chosen: <c>declared</c> (<c>event_time: true</c> on the sink
/// entity's or the written pipeline's columns), <c>freshness_check</c> (the column of the written pipeline's freshness
/// check) or <c>upstream</c> (the one incremental cursor or declared event time upstream of the written
/// pipeline).</summary>
public sealed record EventTimeColumn(string Column, string Source)
{
    public const string Declared = "declared";
    public const string FreshnessCheck = "freshness_check";
    public const string Upstream = "upstream";

    /// <summary>True when the author named the column, so a run that cannot use it says why instead of staying
    /// silent.</summary>
    public bool IsDeclared => Source == Declared;

    /// <summary>The written pipeline is a view: reading the newest value would run the view again, so a run reports
    /// why instead. Only a declared column is kept over a view.</summary>
    public bool OverView { get; init; }
}

/// <summary>The single upstream <c>sync: {mode: cdc}</c> dataset a merge output's
/// <c>on_delete: delete</c>/<c>soft</c> delete keys are routed from. See
/// <see cref="SinkOutputDef.CdcDeleteOrigin"/>.</summary>
public sealed record CdcOrigin(string Source, string Dataset);

/// <summary>Definition for Check nodes: carries the owning pipeline's name alongside the check
/// itself so <c>CheckExecutor</c> can build <c>staging.&lt;pipeline&gt;</c> without parsing the node's
/// name. Purely a presentation-layer wrapper -- <c>DagCompiler</c>'s canonical-hash input for a check
/// node is kind/pipeline name/check type/columns/options only. <see cref="SampleValues"/> is the fully
/// resolved <c>perCheckOverride ?? projectDefault ?? true</c> opt-out flag -- a *runtime execution*
/// flag consumed only by <see cref="Pz.Engine.Checks.CheckExecutor"/>, deliberately excluded from that
/// canonical-hash input so toggling it never changes a NodeId or golden compile output.</summary>
public sealed record CheckNodeDef(string PipelineName, CheckDef Check, bool SampleValues = true)
{
    /// <summary><c>severity: warn</c>: violations are reported on a check that succeeds.</summary>
    public bool Warn { get; init; }

    /// <summary>The resolved <c>blocks: sink</c> (the check's own, else <c>engine.check_blocks</c>, for an error-severity
    /// check only): every sink write downstream of the checked pipeline depends on this check, so a failing check
    /// skips them. Not part of any NodeId.</summary>
    public bool BlocksSinks { get; init; }
}
