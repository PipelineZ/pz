using Pz.Core.Model;

namespace Pz.Core.Templating;

public sealed record RenderContext(PzProject Project, string RunId, DateTimeOffset RunStartedAt)
{
    public IReadOnlyDictionary<string, string> Env { get; init; } = new Dictionary<string, string>();

    /// <summary>True when the project came from unsaved editor text. The renderer then refuses loops,
    /// assignments, functions and captures, and bounds rendering in time and output. Carried here rather
    /// than read from the ambient overlay scope, because a session renders after that scope has ended.</summary>
    public bool Untrusted { get; init; }
}

/// <summary>
/// <see cref="InlineBindings"/> carries every <c>sink(&lt;sink&gt;, &lt;output&gt;)</c> call a pipeline's
/// template recorded — separate from <see cref="Dependencies"/> because a sink binding is
/// not a DAG dependency edge, it's a claim on a sink output that <c>DagCompiler</c> resolves/validates
/// (PZ0201/PZ0206/PZ0207/PZ0208) once every pipeline has rendered.
/// </summary>
public sealed record RenderResult(string Sql, IReadOnlySet<DepRef> Dependencies)
{
    public IReadOnlyList<InlineSinkBinding> InlineBindings { get; init; } = [];
    public IReadOnlyList<WatermarkRef> WatermarkRefs { get; init; } = [];

    /// <summary>Where every <c>source()</c>/<c>sink()</c> call sits in the pipeline file, in call order.</summary>
    public IReadOnlyList<CallSite> CallSites { get; init; } = [];

    /// <summary>True when the pipeline's SQL referenced the <c>run_id</c> and/or <c>run_started_at</c>
    /// constants -- both change every run, so rendered SQL that embeds either one changes the
    /// Pipeline NodeId every run too, defeating `pz retry`'s node-id matching against a prior run.
    /// DagCompiler turns this into a once-per-pipeline compile warning (PZ0232); it does NOT change
    /// how the NodeId itself is computed -- the hash stays a pure function of the rendered SQL text,
    /// exactly as every other pipeline's does.</summary>
    public bool UsesRunIdentity { get; init; }
}

/// <summary>One <c>sink(&lt;sink&gt;, &lt;output&gt;)</c> call recorded by <see cref="TemplateRenderer"/>.
/// Names are carried verbatim (not re-derived from the rendered marker text) so sink/output names
/// containing underscores round-trip exactly — see <c>DagCompiler</c>'s prefix-extraction stage.
///
/// <see cref="Write"/> carries the call's keyword arguments, which is where every write option lives.
/// It rides this record rather than the rendered marker so the marker text — and therefore prefix
/// extraction and the bracket fan-out form — stays independent of the write options. Defaulted to
/// <see cref="SinkWriteOptions.Default"/>, so a call that passes no kwargs takes the write
/// defaults.</summary>
public sealed record InlineSinkBinding(string Sink, string Output, SinkWriteOptions Write,
    bool DeclaredAtCallSite = false)
{
    /// <summary>The text <c>sink()</c> renders in place of the call; DagCompiler recognizes it verbatim
    /// when it strips the leading INSERT statement.</summary>
    public string Marker => $"__pz_sink__{Sink}__{Output}__";

    public InlineSinkBinding(string Sink, string Output)
        : this(Sink, Output, SinkWriteOptions.Default)
    {
    }
}

/// <summary>One <c>watermark(&lt;source&gt;, &lt;dataset&gt;)</c> call recorded by TemplateRenderer. The
/// sentinel is the deterministic string literal the call renders to — DagCompiler's inference and
/// the executors' substitution both key on it verbatim.</summary>
public sealed record WatermarkRef(string SourceName, string Dataset)
{
    public string Sentinel => $"__pz_watermark__{SourceName}__{Dataset}__";
}

public abstract record DepRef
{
    private DepRef() { }
    /// <summary><paramref name="Read"/> carries the read options the call site declared, and
    /// <paramref name="DeclaredAtCallSite"/> records whether the author typed ANY kwarg -- DagCompiler
    /// needs the distinction, not the parsed value, because a kwarg equal to the default is still a
    /// declaration and colliding with `entities: &lt;e&gt;: read:` is PZ0341.</summary>
    public sealed record Source(string SourceName, string Dataset, SourceReadOptions Read,
        bool DeclaredAtCallSite) : DepRef
    {
        public Source(string SourceName, string Dataset)
            : this(SourceName, Dataset, SourceReadOptions.Default, false)
        {
        }
    }
    public sealed record Pipeline(string Name) : DepRef;
}
