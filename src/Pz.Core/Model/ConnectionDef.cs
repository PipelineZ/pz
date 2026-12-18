using Pz.Core.Validation;

namespace Pz.Core.Model;

/// <summary>Where one <c>entities: &lt;e&gt;: read:</c> or <c>write:</c> block sits in connections.yml: the key's
/// range, the value's range and the range of each entry inside the block.
/// <paramref name="EntityKey"/> is the entity's own key and <paramref name="OnlyDirection"/> says the block is
/// the only direction the entity declares; <paramref name="Options"/> is the block as the loader read it
/// (null when it is not a mapping).</summary>
public sealed record EntityBlock(PzSpan Key, PzSpan Value, IReadOnlyDictionary<string, EntityEntry> Entries,
    PzSpan EntityKey, bool OnlyDirection, IReadOnlyDictionary<string, object?>? Options);

/// <summary>One entry (<c>strategy: append</c>) of an <see cref="EntityBlock"/>.</summary>
public readonly record struct EntityEntry(PzSpan Key, PzSpan Value);

/// <summary>The blocks of one connection, keyed <c>(entity, "read"|"write")</c>. Positions say nothing about what a
/// project means, so any two of these are equal: a <see cref="ConnectionDef"/> compares by content only.</summary>
public sealed class EntityBlocks : IEquatable<EntityBlocks>
{
    public static readonly EntityBlocks Empty = new(new Dictionary<(string Entity, string Direction), EntityBlock>(), "");

    public EntityBlocks(IReadOnlyDictionary<(string Entity, string Direction), EntityBlock> blocks, string text)
    {
        Blocks = blocks;
        Text = text;
    }

    /// <summary>The text of connections.yml the ranges refer to.</summary>
    public string Text { get; }

    public IReadOnlyDictionary<(string Entity, string Direction), EntityBlock> Blocks { get; }

    public EntityBlock? Find(string entity, string direction) =>
        Blocks.TryGetValue((entity, direction), out var block) ? block : null;

    public bool Equals(EntityBlocks? other) => other is not null;

    public override bool Equals(object? obj) => obj is EntityBlocks;

    public override int GetHashCode() => 0;
}

/// <summary>A connection is a place with credentials. One record covers both directions, because
/// <c>warehouse</c> read from and <c>warehouse</c> written to are one database — one concurrency
/// budget, one rate limiter, one circuit breaker (see
/// <c>Pz.Engine.Execution.InstanceKey</c>). Direction is the function a pipeline calls, not the block
/// an author declared.
///
/// <paramref name="Datasets"/> is the read side, loaded from YAML. <see cref="Outputs"/> is the write
/// side, synthesized by <c>DagCompiler</c> from the sink() call sites — hence an init-only property
/// with an empty default rather than a positional parameter: the loader never fills it.
///
/// <paramref name="AllowUnsignedExtensions"/> opts this connection's native scans/copies out of the
/// planner's unsigned-packaged-extension gate (PZ0359, <c>Pz.Engine.Planning.ExecutionPlanner</c>) --
/// a `LOAD '&lt;path&gt;'` setup statement DuckDB never signature-verifies, as opposed to a bare
/// `LOAD &lt;name&gt;` resolved from DuckDB's own signed repository.</summary>
public sealed record ConnectionDef(string Name, string Connector,
    IReadOnlyDictionary<string, object?> Connection, IReadOnlyList<DatasetDef> Datasets, string FilePath,
    RetryDef? Retry = null, int? MaxConcurrency = null, RateLimitDef? RateLimit = null,
    bool AllowUnsignedExtensions = false)
{
    public IReadOnlyList<OutputDef> Outputs { get; init; } = [];

    /// <summary>Where the <c>entities:</c> read/write blocks sit in connections.yml, for diagnostics and fixes.</summary>
    public EntityBlocks Blocks { get; init; } = EntityBlocks.Empty;

    /// <summary>The write options an <c>entities: &lt;e&gt;: write:</c> block declared, keyed by entity
    /// name. The YAML half of the two write surfaces --
    /// <c>DagCompiler</c> takes these when a sink() call passed no kwargs, the call's kwargs when it did,
    /// and refuses when both (PZ0341). There is never a merge of the two.</summary>
    public IReadOnlyDictionary<string, SinkWriteOptions> EntityWrites { get; init; } =
        new Dictionary<string, SinkWriteOptions>();

    /// <summary>The connection's own <c>description:</c> and <c>owner:</c>. Intent only: no NodeId reads them.</summary>
    public string? Description { get; init; }

    public string? Owner { get; init; }

    /// <summary>What each entity's block says about itself (<c>description</c>, <c>owner</c>, <c>columns</c>),
    /// keyed by entity name. Intent only: no NodeId reads it.</summary>
    public IReadOnlyDictionary<string, EntityIntent> EntityIntents { get; init; } =
        new Dictionary<string, EntityIntent>();
}
