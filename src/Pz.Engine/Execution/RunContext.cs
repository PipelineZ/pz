using System.Collections.Concurrent;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Planning;
using Pz.Engine.Resilience;
using Pz.Engine.State;

namespace Pz.Engine.Execution;

/// <summary>Every optional member defaults to null (or its "off" value) so a directly-constructed
/// <see cref="RunContext"/> — a test, or a caller with no planning step — is a valid one.
///
/// <paramref name="Plan"/>: executors that consult it must fall back to
/// <see cref="ExecutionPlan.StrategyFor"/>'s default when it is null.
/// <paramref name="Batch"/>: the configured
/// <c>engine.batch_bytes</c> shaping, or null when unset/not constructed by a caller that plans batch
/// sizing — <see cref="EffectiveBatch"/> is what every batch-producing executor should actually use.
/// <paramref name="Watermarks"/>/<paramref name="FullRefresh"/>/<paramref name="Notice"/> default to
/// "no watermark store"/"not a full refresh"/"no notice sink": <see cref="SourceLoadExecutor"/>
/// reads the prior watermark for an incremental dataset via <see cref="Watermarks"/> unless
/// <see cref="FullRefresh"/> is set (full-refresh skips only the read side — capture and
/// advancement still run), and routes <see cref="Pz.Engine.State.WatermarkStore.Get"/>'s corrupt-file
/// notice through <see cref="Notice"/> for the CLI layer to render.
/// <paramref name="Time"/> mirrors <see cref="Batch"/>/<see cref="EffectiveBatch"/>
/// — <see cref="EffectiveTime"/> is what every time-consuming executor should actually use; tests inject
/// a fake clock so stall attribution is asserted deterministically instead of over load-sensitive wall
/// time.
/// <paramref name="Breakers"/> (see <see cref="BreakerRegistry"/>'s
/// own null-object design): absent means "no <c>engine.breaker:</c> configured for this run", and
/// <see cref="KindDispatchingExecutor"/>'s gate is a no-op whenever this is null.
/// <paramref name="Reuse"/> is non-null only on a <c>pz retry</c> run — SourceLoads present in the
/// manifest copy the failed run's staged table instead of extracting.
/// <paramref name="SyncState"/> mirrors <see cref="Watermarks"/> but for
/// `sync:` datasets — <see cref="SourceLoadExecutor"/> reads the prior opaque sync-state token for a
/// sync dataset via <see cref="SyncState"/> unless <see cref="FullRefresh"/> is set (same read-side gate
/// as watermarks), and <see cref="Pz.Engine.State.SyncStateAdvancement"/> is the only writer.
/// <paramref name="RateLimiters"/>: unlike <see cref="Breakers"/> —
/// null unless <c>engine.breaker:</c> is configured — production constructs this registry
/// UNCONDITIONALLY, since budget-hint pacing must work for a gated connector even when no
/// <c>rate_limit:</c> appears anywhere in the project; null here only ever means "a test built a
/// RunContext directly, without a registry" — <see cref="SourceLoadExecutor"/>/<see cref="SinkWriteExecutor"/>
/// still hand a gate-aware connector an <see cref="Resilience.OperationGate"/> in that case (op-level
/// retry alone, with no pacing behind it).
/// <paramref name="SchemaBaselines"/>/<paramref name="OnSourceDrift"/>:
/// <see cref="SchemaDriftGate"/> is the sole reader of both — null <see cref="SchemaBaselines"/>
/// (every direct-built test <see cref="RunContext"/>) and the default <see cref="DriftPolicy.Ignore"/>
/// both independently short-circuit the gate before it ever runs a DESCRIBE.</summary>
public sealed record RunContext(IDuckSession Duck, ConnectorRegistry Connectors, RunPaths Paths, IRunEvents Events,
    ExecutionPlan? Plan = null, BatchOptions? Batch = null, WatermarkStore? Watermarks = null,
    bool FullRefresh = false, Action<string>? Notice = null, TimeProvider? Time = null,
    BreakerRegistry? Breakers = null, ReuseManifest? Reuse = null, SyncStateStore? SyncState = null,
    RateLimiterRegistry? RateLimiters = null, SchemaBaselineStore? SchemaBaselines = null,
    DriftPolicy OnSourceDrift = DriftPolicy.Ignore)
{
    private readonly ConcurrentDictionary<string, byte> _connectorNotices =
        new(StringComparer.Ordinal);

    /// <summary>What a notice-aware source or sink is handed. Each distinct text is delivered once per
    /// run and per connection, twice over: to <see cref="Notice"/>, led by the connection's name, and as
    /// a <c>connector_log</c> run event at <c>"warn"</c> that names the connection in its own field.
    /// Every node opens its own source or sink, so what a connector has to say about its CONNECTION
    /// would otherwise repeat once per entity read through it. The run's secrets are masked in the text, though a
    /// connector still must not put a configured value in it. Null when the run has no notice sink.
    /// `with`-clones share the set, which is right: it is per-run state.</summary>
    public Action<string>? ConnectorNoticeFor(string connection) => Notice is not { } deliver
        ? null
        : message =>
        {
            if (Secrets is { } secrets)
            {
                message = NativeStatementRedactor.MaskSecrets(message, secrets);
            }

            if (_connectorNotices.TryAdd($"{connection}\n{message}", 0))
            {
                deliver($"{connection}: {message}");
                Events.SafeConnectorLog(connection, "warn", message);
            }
        };

    /// <summary>Side-band slot for the delivery stats of a sink attempt that
    /// FAILED — <see cref="SinkWriteExecutor"/> records here just before rethrowing (the thrown
    /// exception stays the retry vehicle), and <see cref="KindDispatchingExecutor"/> consumes
    /// (TryRemove) when materializing the terminal Failed NodeResult. Observability side-band
    /// only, never control flow. A get-only property with an initializer: `with`-clones share
    /// the same dictionary instance, which is exactly right — the slot is per-run state.</summary>
    public ConcurrentDictionary<NodeId, DeliveryStats> DeliveryFailures { get; } = new();

    /// <summary>Where in its pipeline file a failed Pipeline node's SQL broke, when DuckDB said and the position maps
    /// back with certainty (<see cref="Pz.Core.Validation.SqlErrorLocator"/>). <see cref="PipelineExecutor"/> records
    /// it before rethrowing; <see cref="KindDispatchingExecutor"/> consumes it (TryRemove) into the terminal result's
    /// diagnostic. Same shape and lifetime as <see cref="DeliveryFailures"/>.</summary>
    public ConcurrentDictionary<NodeId, Pz.Core.Validation.PzSpan> FailureLocations { get; } = new();

    /// <summary>Which attempt at each node is currently executing, from 1.
    /// <see cref="KindDispatchingExecutor"/> owns the retry loop and stamps this before every call into
    /// the inner executor; <see cref="SinkWriteExecutor"/> reads it to fill
    /// <see cref="Pz.Connectors.Abstractions.OutputSpec.Attempt"/>, so a sink that can record a durable
    /// progress marker can tell a retry from a first attempt. Same shape and lifetime as
    /// <see cref="DeliveryFailures"/>: per-run state that `with`-clones share, and an absent entry means
    /// attempt 1 (a directly-built RunContext in a test, or an executor invoked without the retry
    /// loop).</summary>
    public ConcurrentDictionary<NodeId, int> Attempts { get; } = new();

    /// <summary>The cdc datasets whose snapshot (a first run, or a full refresh) created server-side change-capture
    /// state in this run, by node, with the sync-state token that state starts at. <see cref="SourceLoadExecutor"/>
    /// records one when a snapshot partition reports its token, whether the node then succeeds or fails; the CLI
    /// then drops that state for every entry the sync-state store did not end up holding, so a snapshot whose
    /// ingest or sink failed leaves nothing behind that the next run would refuse. Per-run state that `with`-clones
    /// share, like <see cref="Attempts"/>.</summary>
    public ConcurrentDictionary<NodeId, string> CdcSnapshotTokens { get; } = new();

    /// <summary>Per-node <see cref="NodeFactsRecorder"/>s, shared by `with`-clones like <see cref="Attempts"/>.
    /// Executors record the tier and stage times here; <see cref="KindDispatchingExecutor"/> attaches them.</summary>
    public ConcurrentDictionary<NodeId, NodeFactsRecorder> Facts { get; } = new();

    public NodeFactsRecorder FactsFor(NodeId id) => Facts.GetOrAdd(id, static _ => new NodeFactsRecorder());

    /// <summary>Per-node connector-reported stats, shared by `with`-clones like <see cref="Facts"/>. One
    /// accumulator spans every attempt at a node, so retries sum rather than overwrite.</summary>
    public ConcurrentDictionary<NodeId, ConnectorStatsAccumulator> Remote { get; } = new();

    public ConnectorStatsAccumulator RemoteFor(NodeId id) =>
        Remote.GetOrAdd(id, static _ => new ConnectorStatsAccumulator());

    private readonly ConcurrentDictionary<string, byte> _statsNotices =
        new(StringComparer.Ordinal);

    /// <summary>Tells the user, once per run and per (connector, rule), that a connector reported a stat the
    /// contract refuses. The text names the rule and never the offending value or name.</summary>
    public void NoteStatsDrops(string connector, StatsDrop drops)
    {
        if (Notice is not { } deliver)
        {
            return;
        }

        foreach (var flag in Enum.GetValues<StatsDrop>())
        {
            if (flag == StatsDrop.None || (drops & flag) == 0)
            {
                continue;
            }

            if (_statsNotices.TryAdd($"stats\n{connector}\n{flag}", 0))
            {
                deliver($"connector '{connector}' reported a stat that breaks '{RuleName(flag)}'; it was dropped");
            }
        }
    }

    private static string RuleName(StatsDrop flag) => flag switch
    {
        StatsDrop.NegativeOrNonFinite => "non-negative finite value",
        StatsDrop.InvalidCostUnit => "cost unit format",
        StatsDrop.SecondCostUnit => "one cost unit per node",
        StatsDrop.InvalidExtraName => "extra name format",
        _ => "at most 8 extras",
    };

    /// <summary><c>engine.node_timeout</c>: the longest one attempt of one node may run before
    /// <see cref="KindDispatchingExecutor"/> cancels it. Null is unbounded.</summary>
    public TimeSpan? NodeTimeout { get; init; }

    /// <summary>project.yml's <c>profile:</c> block (and <c>PZ_PROFILE=off</c>): whether, and how, a node's landed or
    /// materialized table is profiled. The default opts nothing in, so a context built without it profiles nothing.</summary>
    public Pz.Core.Model.ProfileSettings Profile { get; init; } = new();

    /// <summary>Replaces the profile computation; null uses the DuckDB implementation. A test seam.</summary>
    public Pz.Engine.Profiling.ProfileCollector? ProfileCollector { get; init; }

    /// <summary>Set only by <c>pz preview --fresh</c>: the most rows any source read may land. Connectors get it
    /// as <see cref="ReadHints.Limit"/> and the engine stops reading at it either way. Null is uncapped. A
    /// runtime setting: never part of a NodeId or the SourceLoad hash.</summary>
    public long? SourceSliceRows { get; init; }

    /// <summary>Set only by a sandbox run: the check <see cref="SinkWriteExecutor"/> makes before it opens any sink
    /// connector, so a write that was not redirected to the sandbox database fails the node instead of reaching a
    /// real target. Null for every other run.</summary>
    public SandboxSinkGuard? SandboxGuard { get; init; }

    /// <summary>Set when policy caps what a real run may write; null otherwise (no limit, nothing counted).</summary>
    public WriteBudget? WriteBudget { get; init; }

    /// <summary>Set by <c>--log-sql</c>: Pipeline nodes and <c>custom_sql</c> checks publish the statement they
    /// hand DuckDB (<see cref="IRunEvents.NodeSql"/>). Off by default, because <c>env()</c> can inline a secret
    /// into SQL and pz has no masker.</summary>
    public bool LogSql { get; init; }

    /// <summary>The values a failure's diagnostic message must mask (<see cref="Execution.RunSecrets"/>). Null: no
    /// secrets are known, and the diagnostic message is masked like the legacy one, every literal.</summary>
    public RunSecrets? Secrets { get; init; }

    /// <summary>Which values a failing check's sample withholds. Null (a directly built context) masks nothing.</summary>
    public Pz.Engine.Checks.CheckSampleMask? CheckSamples { get; init; }

    /// <summary>Every column any node of the compiled project marks redact or pii, whatever the selection: what each
    /// profile records as marked when the run compiled, since a reader withholds by column name across the project.
    /// Null (a directly built context) records each node's own marks.</summary>
    public IReadOnlyList<string>? ProjectMarks { get; init; }

    /// <summary>Publishes <paramref name="sql"/> for <paramref name="node"/>'s current attempt when
    /// <see cref="LogSql"/> is set; never throws.</summary>
    public void PublishNodeSql(DagNode node, string sql)
    {
        if (!LogSql)
        {
            return;
        }

        var attempt = Attempts.TryGetValue(node.Id, out var current) ? current : 1;
        Events.SafeNodeSql(node, attempt, sql);
    }

    /// <summary>Per-run memo of native setup statements (extension installs, secrets, session
    /// settings, attaches) already issued on <see cref="Duck"/> — see <see cref="NativeSetupLedger"/>.
    /// Same shape and lifetime as <see cref="DeliveryFailures"/>/<see cref="Attempts"/>: a get-only
    /// property with an initializer, so `with`-clones share the same ledger instance, which is exactly
    /// right — the memo is per-run state, not per-node. Built from <see cref="Duck"/> at construction
    /// (not lazily against whichever session an executor happens to pass), so the ledger can only ever
    /// be asked to run a statement against the session it is bound to. A `with`-clone that also
    /// replaces <see cref="Duck"/> would keep the ORIGINAL session's ledger — bound to a record field's
    /// value at construction time, a positional-record initializer does not re-run on `with` — but no
    /// production code clones a RunContext with a different Duck.</summary>
    internal NativeSetupLedger SetupLedger { get; } = new(Duck);

    /// <summary><see cref="Batch"/> when set, else <see cref="BatchOptions.Default"/> (32MB / 122,880
    /// rows) — every batch-producing site (universal source reads, egress) should read this, not
    /// <see cref="Batch"/> directly, so a RunContext built without an explicit Batch still gets the
    /// default shaping.</summary>
    public BatchOptions EffectiveBatch => Batch ?? BatchOptions.Default;

    /// <summary><see cref="Time"/> when set, else <see cref="TimeProvider.System"/> — mirrors
    /// <see cref="EffectiveBatch"/>.</summary>
    public TimeProvider EffectiveTime => Time ?? TimeProvider.System;

    /// <summary>When the run started: what <c>until: now</c> resolves to, the same for every node of the run.</summary>
    public DateTimeOffset StartedAt { get; init; } = (Time ?? TimeProvider.System).GetUtcNow();
}
