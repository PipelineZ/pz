using System.Globalization;
using System.Diagnostics;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Diagnostics.Otel;
using Pz.DuckDb;
using Pz.Engine.Planning;
using Pz.Engine.Resilience;

namespace Pz.Engine.Execution;

/// <summary>Writes the staging relation backing a sink output through the sink connector's write
/// session, guaranteeing exactly one of Commit/Abort per the ISink contract.</summary>
public sealed class SinkWriteExecutor : INodeExecutor
{
    public async Task<NodeResult> ExecuteAsync(DagNode node, RunContext ctx, CancellationToken ct)
    {
        var def = (SinkOutputDef)node.Definition;
        var facts = ctx.FactsFor(node.Id);

        if (ctx.SandboxGuard is { } guard && guard.Check(def) is { } escape)
        {
            return NodeResult.Failed(node, escape);
        }

        if (!ctx.Connectors.TryGetSink(def.Sink.Connector, out var connector))
        {
            var error = new PzError(PzErrorCode.ConnectorNotInstalled,
                $"connector '{def.Sink.Connector}' is not installed", def.Sink.FilePath, null,
                "run 'pz restore'");
            return NodeResult.Failed(node, error);
        }

        var relation = StagingNames.ForSinkInput(def.Output.Input);

        await using var sink = await connector.OpenAsync(
            ctx.Connectors.ConfigFor(def.Sink), ct).ConfigureAwait(false);

        // Hand a gate-aware sink its operation gate before any plan/write call. The gate exists even
        // with no pacing registry (op-level retry alone).
        OperationGate? gate = null;
        if (sink is IOperationGateAware gateAware)
        {
            gate = new OperationGate(RetryPolicyResolver.Resolve(node), ctx.RateLimiters?.For(node),
                Random.Shared, Task.Delay);
            gateAware.UseOperationGate(gate);
        }

        // Called once per open, like UseOperationGate above: state a connector keeps past this open (a refused
        // sign-in) is scoped to this run, and a key a retried attempt must reproduce can use the node id.
        if (sink is IRunContextAware runAware)
        {
            runAware.UseRunContext(new ConnectorRunContext(ctx.Paths.RunId, node.Id.Value) { StartedAt = ctx.StartedAt });
        }

        // Called once per open, like UseOperationGate above. The callback itself delivers each distinct
        // text once per RUN: other nodes open the same connection and would say the same thing.
        if (sink is INoticeAware noticeAware && ctx.ConnectorNoticeFor(def.Sink.Name) is { } connectorNotice)
        {
            noticeAware.UseNotice(connectorNotice);
        }

        var spec = SpecBuilder.ForSinkOutput(def);

        // A merge cannot match a NULL key: ON CONFLICT (pg) / MERGE ... ON (mssql) never join on NULL, so a
        // null-keyed row (a) collapses within the batch -- the key-dedup (DISTINCT ON / ROW_NUMBER over the
        // keys) treats all NULLs as one group and keeps a single arbitrary survivor -- and (b) is re-inserted
        // on every run, since it never matches an existing target row. That is silent data loss plus unbounded
        // duplication, violating the merge = effectively-once delivery guarantee. Fail loudly ahead of BOTH tiers:
        // before the native COPY statement below and before any universal session opens (mirroring the
        // CDC-deletes PZ0340 guard further down). A native MERGE is no exception -- its ON clause never joins
        // on NULL either. Runtime-only: a nullable key column is legal DDL; only the actual presence of a
        // NULL value in the staged input is the defect.
        if (string.Equals(def.Output.Mode, "merge", StringComparison.Ordinal) && def.Output.Keys.Count > 0)
        {
            // One grouped scan answers both guards: null-key rows (summed per group, so a NULL in any
            // key column counts) and the duplicate groups / extra rows. Packed into one string since a
            // scalar read returns a single value.
            var keyColumns = def.Output.Keys.Select(ArrowInterop.QuoteQualified).ToList();
            var keyList = string.Join(", ", keyColumns);
            var nullKeyPredicate = string.Join(" or ", keyColumns.Select(k => k + " is null"));
            var guardCounts = (await ctx.Duck.ScalarAsync<string>(
                "select concat_ws(chr(30), " +
                "coalesce(sum(cnt) filter (where null_key), 0), " +
                "count(*) filter (where cnt > 1), " +
                "coalesce(sum(cnt - 1) filter (where cnt > 1), 0)) " +
                $"from (select count(*) as cnt, ({nullKeyPredicate}) as null_key from {relation} group by {keyList}) g",
                ct).ConfigureAwait(false)).Split('\u001e');
            var nullKeyRows = long.Parse(guardCounts[0], CultureInfo.InvariantCulture);
            var duplicateGroups = long.Parse(guardCounts[1], CultureInfo.InvariantCulture);
            var extraRows = long.Parse(guardCounts[2], CultureInfo.InvariantCulture);
            if (nullKeyRows > 0)
            {
                var nullMergeKeyError = new PzError(PzErrorCode.MergeKeyNull,
                    $"output '{def.Output.Name}': merge key(s) [{string.Join(", ", def.Output.Keys)}] are null " +
                    $"in {nullKeyRows} row(s) of the staged input -- a merge cannot match a null key, so those " +
                    "rows would silently collapse within the batch and re-insert (duplicate) on every run",
                    def.Sink.FilePath, null,
                    "coalesce or filter out the null merge keys in the pipeline (a null key can't identify a " +
                    "target row), or use write.strategy: append with duplicates: accept if duplicates are acceptable");
                return NodeResult.Failed(node, nullMergeKeyError);
            }

            // Duplicate merge keys within one staged batch collapse to a
            // single connector-determined survivor -- physical staging order (e.g. postgres's
            // `distinct on ... ctid desc`), NOT cursor order -- so a stale row can silently beat the newer
            // one while the watermark still advances past both, and `partitions:` makes the pick
            // nondeterministic. That collapse is the sink ABI's documented Absorb contract (a native-copy sink
            // dedups its staged side inside the generated MERGE for the same reason) and legitimate
            // for event-log-shaped inputs, so unlike the NULL-key guard above this stays a warning, not a
            // failure: an event with counts only (never row values), so the author can dedup
            // deterministically in the pipeline when a specific row must win.
            //
            // A declared `duplicates:` policy replaces that arbitrary pick: `fail` refuses the batch,
            // `latest` drains through a view that keeps one row per key, chosen by `order_by`.
            if (extraRows > 0)
            {
                switch (def.Output.Duplicates)
                {
                    case DuplicatesPolicy.Fail:
                        return NodeResult.Failed(node, new PzError(PzErrorCode.MergeKeyDuplicatesRefused,
                            $"output '{def.Output.Name}': {duplicateGroups} merge key group(s) on " +
                            $"[{string.Join(", ", def.Output.Keys)}] repeat in the staged input ({extraRows} extra " +
                            "row(s)), and duplicates: fail refuses to keep an arbitrary row per key",
                            def.Sink.FilePath, null,
                            "dedup in the pipeline so each key appears once, or set duplicates: latest with " +
                            "order_by: [<column>] to keep the row with the highest value"));
                    case DuplicatesPolicy.Latest:
                        var latest = await LatestPerKeyAsync(node, def, relation, keyList, ctx, ct).ConfigureAwait(false);
                        if (latest.Error is not null)
                        {
                            return NodeResult.Failed(node, latest.Error);
                        }

                        relation = latest.Relation!;
                        break;
                    default:
                        ctx.Events.SafeMergeKeyDuplicatesDetected(node, def.Output.Name, def.Output.Keys,
                            duplicateGroups, extraRows);
                        break;
                }
            }
        }

        if (ctx.Plan?.StrategyFor(node.Id) == EdgeStrategy.NativeCopy && sink.TryGetNativeCopy(spec, out var copy))
        {
            // No separate egress/write split for the native-copy tier: DuckDB's COPY statement reads
            // and writes atomically in one shot, so there is no seam to split on.
            facts.Strategy = NodeFacts.NativeCopy;
            using var writeStage = facts.Stage("write");

            var nativeRows = await ctx.Duck.ScalarAsync<long>($"select count(*) from {relation}", ct).ConfigureAwait(false);
            writeStage.SetRows(nativeRows);
            foreach (var statement in copy.SetupStatements)
            {
                await ctx.SetupLedger.ExecuteOnceAsync(statement, ct).ConfigureAwait(false);
            }

            // Planning (ExecutionPlanner's TryGetNativeCopy probe) must be side-effect-free, so the
            // connector's probe never creates the output directory itself — the engine creates
            // whatever temp/final parent directories this COPY needs right here, at execution time.
            foreach (var move in copy.Finalizations)
            {
                CreateParentDirectory(move.TempPath);
                CreateParentDirectory(move.FinalPath);
            }

            try
            {
                var source = copy.NestedAsJson
                    ? await StagedColumns.NestedAsJsonAsync(ctx.Duck, relation, ct).ConfigureAwait(false)
                    : relation;
                await ctx.Duck.ExecuteAsync(copy.CopySql.Replace("{{source}}", source), ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Litter guarantee: never leave a `.pz-native-*` temp file behind when the COPY
                // itself fails, independent of whatever DuckDB does internally on its own failure path.
                foreach (var move in copy.Finalizations)
                {
                    TryDeleteFile(move.TempPath);
                }

                // A connector's CopySql may open its own explicit transaction (e.g. a replace's
                // `begin transaction; delete …; insert …; commit;`) -- DuckDB.NET stops at the first
                // failing statement in the batch, so a mid-batch failure leaves that transaction open
                // on the run's single shared connection: the node's retry would fail with "cannot
                // start a transaction within a transaction" and every later node with "current
                // transaction is aborted". Roll back best-effort before rethrowing -- CancellationToken.None,
                // never `ct`: a run cancellation racing the failure must not skip this and leave the
                // connection stuck. Swallow only "no transaction is active" (the batch's BEGIN never ran,
                // or there was nothing to undo) -- any other rollback failure is a distinct problem and
                // must not be hidden behind it.
                try
                {
                    await ctx.Duck.ExecuteAsync("rollback", CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception rollbackEx)
                    when (rollbackEx.Message.Contains("no transaction is active", StringComparison.OrdinalIgnoreCase))
                {
                }

                // The inner engine message MUST be sanitized (never the raw ex.Message): a DuckDB
                // parser/binder error's "LINE <n>: ..." context block would otherwise echo the
                // COPY statement (and anything embedded in it) verbatim into this NodeResult/log.
                var sanitized = NativeStatementRedactor.SanitizeEngineMessage(ex.Message);
                throw new PzConnectorException(
                    $"native copy statement failed: {sanitized}", isTransient: DuckTransientErrors.IsTransient(ex.Message),
                    innerException: ex);
            }

            foreach (var move in copy.Finalizations)
            {
                File.Move(move.TempPath, move.FinalPath, overwrite: true);
            }

            ctx.WriteBudget?.Reserve(nativeRows, 0, def.Output.Name);
            PzMeters.RowsMoved.Add(nativeRows, NodeMetricTags.Kind[NodeKind.SinkWrite]);
            // Ops: universal tier only -- the native tier never routes through a .NET gate.
            return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Success, nativeRows, TimeSpan.Zero, null);
        }

        // Stamped only now, past the native-copy branch: a COPY has no session to carry a progress
        // marker, and TryGetNativeCopy above (and TryGetSpool below) must see the same spec the planner probed with.
        var stamped = spec with
        {
            Attempt = new WriteAttempt(
                node.Id.Value, ctx.Paths.RunId, ctx.Attempts.TryGetValue(node.Id, out var a) ? a : 1),
        };

        if (ctx.Plan?.StrategyFor(node.Id) == EdgeStrategy.Spool && sink is ISpoolingSink spooling &&
            spooling.TryGetSpool(spec, out var spool))
        {
            facts.Strategy = NodeFacts.Spool;
            using var writeStage = facts.Stage("write");
            var spooled = await SpoolWrite.RunAsync(ctx, node.Id.Value, relation, spool,
                files => spooling.CommitSpoolAsync(stamped, files, ct).AsTask(), ct).ConfigureAwait(false);
            writeStage.SetRows(spooled.RowsWritten);
            ctx.WriteBudget?.Reserve(spooled.RowsWritten, 0, def.Output.Name);
            PzMeters.RowsMoved.Add(spooled.RowsWritten, NodeMetricTags.Kind[NodeKind.SinkWrite]);
            return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Success, spooled.RowsWritten, TimeSpan.Zero, null);
        }

        spec = stamped;

        // The Arrow path carries only the v0 type matrix. A column outside it (STRUCT, LIST, VARIANT,
        // SMALLINT, FLOAT…) fails here, before the connector opens a write session, naming every such column
        // and the cast that fixes it; otherwise the drain would fail partway with nothing but the Arrow type.
        Apache.Arrow.Schema schema;
        try
        {
            schema = await ctx.Duck.GetResultSchemaAsync($"select * from {relation}", ct).ConfigureAwait(false);
        }
        catch (UnsupportedArrowTypeException ex)
        {
            return NodeResult.Failed(node, await StagedColumns.UnsupportedForArrowAsync(ctx.Duck, relation,
                [.. ex.Columns.Select(c => c.Name)], nestedOnly: false, def.Output.Name, def.Sink.Connector,
                def.Sink.FilePath, ct).ConfigureAwait(false));
        }

        // STRUCT/LIST/MAP cross the Arrow path, but only to a sink that says it writes them.
        if (!connector.Capabilities.HasFlag(ConnectorCapabilities.NestedTypes)
            && schema.FieldsList.Where(f => ArrowColumnConcat.IsNested(f.DataType)).Select(f => f.Name).ToList() is
                { Count: > 0 } nested)
        {
            return NodeResult.Failed(node, await StagedColumns.UnsupportedForArrowAsync(ctx.Duck, relation, nested,
                nestedOnly: true, def.Output.Name, def.Sink.Connector, def.Sink.FilePath, ct).ConfigureAwait(false));
        }

        if (connector.Capabilities.HasFlag(ConnectorCapabilities.TextLengthStats))
        {
            var stringColumns = schema.FieldsList
                .Where(f => f.DataType.TypeId == Apache.Arrow.Types.ArrowTypeId.String)
                .Select(f => f.Name).ToArray();
            if (stringColumns.Length > 0)
            {
                spec = spec with
                {
                    MaxTextLengths = await ComputeMaxTextLengthsAsync(ctx.Duck, relation, stringColumns, ct)
                        .ConfigureAwait(false),
                };
            }
        }

        // PZ0340 guard -- runs BEFORE BeginWriteAsync (no
        // session opened yet) so a doomed delete drain never delivers a single upsert row. Checks
        // both halves of "the merge keys flow unchanged from the cdc dataset": every declared key
        // column exists in the deletes relation, and none of them is null in any row there.
        if (def.Output.OnDelete is "delete" or "soft" && def.CdcDeleteOrigin is { } cdcOrigin)
        {
            var deletesRelation = StagingNames.DeletesOf(StagingNames.ForSourceLoad(cdcOrigin.Source, cdcOrigin.Dataset));
            var deletesColumns = (await StagedColumns.DescribeAsync(ctx.Duck, deletesRelation, ct).ConfigureAwait(false))
                .Select(c => c.Name).ToHashSet();
            var missingKey = def.Output.Keys.FirstOrDefault(k => !deletesColumns.Contains(k));
            if (missingKey is not null)
            {
                var missingKeyError = new PzError(PzErrorCode.CdcDeleteKeysUnavailable,
                    $"output '{def.Output.Name}': merge key '{missingKey}' is missing from the cdc deletes " +
                    $"relation '{deletesRelation}'",
                    def.Sink.FilePath, null,
                    "on_delete: delete|soft requires the merge keys to flow unchanged from the cdc dataset " +
                    "(rename them in the pipeline's upsert view only)");
                return NodeResult.Failed(node, missingKeyError);
            }

            var nullPredicate = string.Join(" or ", def.Output.Keys.Select(k => ArrowInterop.QuoteQualified(k) + " is null"));
            var nullKeyCount = await ctx.Duck.ScalarAsync<long>(
                $"select count(*) from {deletesRelation} where {nullPredicate}", ct).ConfigureAwait(false);
            if (nullKeyCount > 0)
            {
                var nullKeyError = new PzError(PzErrorCode.CdcDeleteKeysUnavailable,
                    $"output '{def.Output.Name}': merge key(s) [{string.Join(", ", def.Output.Keys)}] are null " +
                    $"in {nullKeyCount} row(s) of the cdc deletes relation '{deletesRelation}'",
                    def.Sink.FilePath, null,
                    "on_delete: delete|soft requires the merge keys to flow unchanged from the cdc dataset " +
                    "(rename them in the pipeline's upsert view only)");
                return NodeResult.Failed(node, nullKeyError);
            }
        }

        var session = await sink.BeginWriteAsync(spec, schema, ct).ConfigureAwait(false);
        var stall = new StallAccumulator(ctx.EffectiveTime);

        // Checkpoint-mode setup. Everything below is skipped for a non-checkpointing session. The
        // fingerprint is computed once per attempt, BEFORE the drain begins (the drain holds the
        // serialized connection).
        var cps = session as ICheckpointingSinkSession;
        SinkDeliveryLedger.Fingerprint? fingerprint = null;
        long resumedRows = 0;
        long lastAcknowledged = 0;
        if (cps is not null)
        {
            await SinkDeliveryLedger.EnsureAsync(ctx.Duck, ct).ConfigureAwait(false);
            fingerprint = await SinkDeliveryLedger.FingerprintAsync(ctx.Duck, relation, ct).ConfigureAwait(false);

            // pz retry's cross-run seed — runs before the local read so
            // the seeded row is found by the very protocol below; TrySeedFromPriorAsync's own
            // first guard keeps a local row authoritative.
            if (ctx.Reuse is { } reuse && reuse.TryGetDeliveryResume(node.Id, out var deliveryResume))
            {
                await SinkDeliveryLedger.TrySeedFromPriorAsync(ctx.Duck, node.Id.Value,
                    PartitionLedger.NodeKey(node), deliveryResume.PriorStagingPath, fingerprint, ct)
                    .ConfigureAwait(false);
            }

            var prior = await SinkDeliveryLedger.ReadAsync(ctx.Duck, node.Id.Value, ct).ConfigureAwait(false);
            if (prior is { } priorRow)
            {
                if (priorRow.AcknowledgedRows > 0 &&
                    priorRow.RelationCount == fingerprint.Count &&
                    priorRow.RelationHash == fingerprint.Hash &&
                    cps.TryResumeFrom(priorRow.AcknowledgedRows))
                {
                    resumedRows = priorRow.AcknowledgedRows;
                    lastAcknowledged = priorRow.AcknowledgedRows;
                }
                else
                {
                    // Any guard failure => scratch: stale prefixes must never survive to a
                    // later attempt or a later pz retry.
                    await SinkDeliveryLedger.ClearAsync(ctx.Duck, node.Id.Value, ct).ConfigureAwait(false);
                }
            }
        }

        // "egress" (reading from staging via QueryArrowAsync below) and
        // "write" (WriteBatchAsync + the eventual Commit) are interleaved seams —
        // this single loop alternates between them per batch rather than running them as two concurrent
        // tasks (unlike SourceLoadExecutor's extract/ingest). Splitting into per-batch spans would be
        // needlessly expensive when a listener IS attached (thousands of spans for a large batch count)
        // for no material tracing benefit, so both stage spans simply cover the whole read+write+commit
        // seam as siblings under the node span (parented explicitly, same trick as SourceLoadExecutor).
        var nodeActivity = Activity.Current;
        try
        {
            // Abort-on-failure applies ONLY to the write phase (below), never to Commit (outside this
            // try/catch, further down): once CommitAsync has been attempted, its outcome — succeeded,
            // in-flight, or failed — is unknown to this caller, and per the Commit-xor-Abort ABI contract
            // Abort must never run after Commit has been attempted, since aborting could unwind a write
            // that actually went through. A write-phase failure, in contrast, has definitely not committed
            // anything yet, so Abort is still the correct and only cleanup.
            //
            // egress/write stage spans are scoped tightly to this write-phase block (disposed in the
            // finally right below, before Commit) rather than lingering through Commit/the metric
            // record below it — so Activity.Current is back to the node span by the time the
            // completion-only pz.rows_moved increment runs, matching SourceLoadExecutor's "ingest" span
            // being scoped tightly around just the IngestArrowAsync call.
            facts.Strategy = NodeFacts.Arrow;
            var egressStage = facts.Stage("egress");
            Activity.Current = nodeActivity;
            var writeStage = facts.Stage("write");

            // Mirrors SourceLoadExecutor.ReportProgress's every-10-batches cadence: bytes must be
            // measured before the batch is disposed below. Hoisted above the write-phase try so the
            // catch below can read rowsSoFar for DeliveryStats.
            var rowsSoFar = 0L;
            var bytesSoFar = 0L;
            var batchCount = 0L;
            var bytesAtLastReport = 0L;
            var batchesAtLastReport = 0L;
            // The in-flight batch's row count, captured just before each
            // WriteBatchAsync call and overwritten every batch. rowsSoFar alone excludes the
            // batch currently being written, which understates a non-checkpointing sink's
            // upper-bound RowsVisible on failure (see the catch block below).
            var inFlightRows = 0L;
            try
            {
                try
                {
                    // Manual enumerator over the egress stream (rather than
                    // `await foreach`) so the producer-side stall — MoveNextAsync waiting on DuckDB to
                    // produce the next batch, i.e. egress/staging is the bottleneck — can be timed
                    // separately from the consumer-side WriteBatchAsync stall below (sink is the
                    // bottleneck). Never per-row.
                    var drainSql = cps is null
                        ? $"select * from {relation}"
                        : resumedRows > 0
                            ? $"select * from {relation} order by all offset {resumedRows}"
                            : $"select * from {relation} order by all";
                    var enumerator = ctx.Duck
                        .QueryArrowAsync(drainSql, ctx.EffectiveBatch.TargetBatchBytes, ct)
                        .GetAsyncEnumerator(ct);
                    try
                    {
                        while (true)
                        {
                            var readStart = stall.Timestamp;
                            bool moved;
                            try
                            {
                                moved = await enumerator.MoveNextAsync().ConfigureAwait(false);
                            }
                            finally
                            {
                                stall.AddProducer(stall.Timestamp - readStart);
                            }

                            if (!moved)
                            {
                                break;
                            }

                            var batch = enumerator.Current;
                            try
                            {
                                var writeStart = stall.Timestamp;
                                inFlightRows = batch.Length;
                                // Before the batch reaches the sink: the abort below then discards a transactional
                                // sink's write, so nothing past the cap commits.
                                ctx.WriteBudget?.Reserve(batch.Length, batch.ApproximateSize(), def.Output.Name);
                                try
                                {
                                    await session.WriteBatchAsync(batch, ct).ConfigureAwait(false);
                                }
                                finally
                                {
                                    stall.AddConsumer(stall.Timestamp - writeStart);
                                }

                                rowsSoFar += batch.Length;
                                bytesSoFar += batch.ApproximateSize();
                                batchCount++;
                                if (cps is not null &&
                                    cps.TryGetAcknowledgedRows(out var acknowledged) &&
                                    acknowledged > lastAcknowledged)
                                {
                                    lastAcknowledged = acknowledged;
                                }

                                if (batchCount % 10 == 0)
                                {
                                    ctx.Events.SafeNodeProgress(node, rowsSoFar, bytesSoFar, batchCount);

                                    // Delta since the last report, not the cumulative running total —
                                    // Counter.Add IS the accumulation.
                                    PzMeters.BytesMoved.Add(bytesSoFar - bytesAtLastReport);
                                    PzMeters.Batches.Add(batchCount - batchesAtLastReport);
                                    bytesAtLastReport = bytesSoFar;
                                    batchesAtLastReport = batchCount;
                                }
                            }
                            finally
                            {
                                batch.Dispose();
                            }
                        }
                    }
                    finally
                    {
                        await enumerator.DisposeAsync().ConfigureAwait(false);
                    }

                    // The delete drain runs AFTER every upsert
                    // batch has been written, still inside this try -- a delete-apply failure routes
                    // through the same AbortAsync path as an upsert-batch failure below (Commit-xor-
                    // Abort's write-phase contract covers both halves of the drain). `on_delete:
                    // ignore` never reaches here; the PZ0340 guard above already proved the merge keys
                    // are present/non-null, so this loop cannot discover that failure mode itself.
                    // Deletes never add to rowsSoFar/RowsMoved (that stays "rows in the output"; raw
                    // per-op counts already live in NodeResult.Cdc from the landing side).
                    if (def.Output.OnDelete is "delete" or "soft" && def.CdcDeleteOrigin is { } deleteOrigin)
                    {
                        // Defense-in-depth (no first-party sink is both): a checkpointing session
                        // composing with a delete drain is a connector defect, not a supported shape.
                        if (cps is not null)
                        {
                            throw new PzConnectorException(
                                $"output '{def.Output.Name}': on_delete cannot be combined with a " +
                                "checkpointing sink session (ICheckpointingSinkSession and " +
                                "IDeleteApplyingWriteSession do not compose)", isTransient: false);
                        }

                        if (session is not IDeleteApplyingWriteSession deleteSession)
                        {
                            throw new PzConnectorException(
                                $"output '{def.Output.Name}': on_delete requires the sink session to implement " +
                                "IDeleteApplyingWriteSession (connector declared ApplyDeletes but its session does not)",
                                isTransient: false);
                        }

                        var deletesRelation = StagingNames.DeletesOf(StagingNames.ForSourceLoad(deleteOrigin.Source, deleteOrigin.Dataset));
                        var keyList = string.Join(", ", def.Output.Keys.Select(ArrowInterop.QuoteQualified));
                        await foreach (var keyBatch in ctx.Duck.QueryArrowAsync(
                            $"select {keyList} from {deletesRelation}", ctx.EffectiveBatch.TargetBatchBytes, ct).ConfigureAwait(false))
                        {
                            using (keyBatch)
                            {
                                await deleteSession.ApplyDeleteKeysAsync(keyBatch, ct).ConfigureAwait(false);
                            }
                        }
                    }
                }
                catch (Exception ex)
                {
                    try
                    {
                        // CancellationToken.None: abort must run to completion even when the failure (including
                        // the write loop observing `ct` itself) was caused by cancellation of `ct` — honoring an
                        // already-canceled token here would risk skipping the very cleanup Commit-xor-Abort exists
                        // to guarantee.
                        await session.AbortAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Suppressed by design: never mask the original write failure with an abort failure.
                    }

                    // Checkpointing sessions confirm rows
                    // intra-batch (e.g. the HTTP sink's ~245 chunk requests per default engine
                    // batch), so a batch that failed mid-write may have already had a prefix of
                    // its own rows acknowledged since the last successful-WriteBatchAsync poll
                    // above. One final poll here -- before recording DeliveryFailures and before
                    // the teardown ledger upsert below -- captures that up-to-the-moment
                    // acknowledgment. The ABI guarantees TryGetAcknowledgedRows must not throw and
                    // reports only destination-confirmed rows, so taking it (when it exceeds what
                    // we already have) can never persist/report a row that was never delivered.
                    if (cps is not null && cps.TryGetAcknowledgedRows(out var ackAtFailure) && ackAtFailure > lastAcknowledged)
                    {
                        lastAcknowledged = ackAtFailure;
                    }

                    // Honesty side-band. Checkpointing sessions report the
                    // exact acknowledged count; non-checkpointing sinks report the handed-over
                    // upper bound, which must include the in-flight batch that was failing (rowsSoFar
                    // alone excludes it and would under-count). Guarded against
                    // OperationCanceledException: a canceled run never builds a Failed NodeResult, so
                    // recording here would be inert (and misleading if ever read).
                    if (ex is not OperationCanceledException && sink.AbortSemantics != AbortSemantics.DiscardsAll)
                    {
                        ctx.DeliveryFailures[node.Id] = new DeliveryStats(
                            SemanticsName(sink.AbortSemantics),
                            cps is not null ? lastAcknowledged : rowsSoFar + inFlightRows,
                            resumedRows);
                    }

                    // Teardown-time ledger persistence -- the enumerator's
                    // own finally has already disposed it (the serialized connection is free),
                    // and a persistence failure must never mask the original write failure. Runs
                    // even on cancellation (unlike the DeliveryFailures recording above): a
                    // Ctrl-C'd run is a prime pz-retry-resume case, and persisting the
                    // acknowledged prefix at teardown is exactly what makes that retry cheap.
                    if (cps is not null && lastAcknowledged > resumedRows && fingerprint is { } fp)
                    {
                        try
                        {
                            await ctx.Duck.ExecuteTransactionAsync(
                                SinkDeliveryLedger.UpsertStatements(node.Id.Value, lastAcknowledged, fp),
                                CancellationToken.None).ConfigureAwait(false);
                        }
                        catch
                        {
                            // Suppressed by design: losing one attempt's checkpoint only means
                            // re-delivery from an earlier prefix -- the safe direction.
                        }
                    }

                    throw;
                }
            }
            finally
            {
                writeStage.SetRows(rowsSoFar);
                egressStage.Dispose();
                writeStage.Dispose();
            }

            // Deliberately outside the write-phase try/catch above and uncaught here: a CommitAsync
            // failure surfaces directly as a Failed NodeResult (KindDispatchingExecutor wraps it as
            // PZ0501) with no Abort call — see the comment above for why.
            var result = await session.CommitAsync(ct).ConfigureAwait(false);
            PzMeters.RowsMoved.Add(result.RowsWritten, NodeMetricTags.Kind[NodeKind.SinkWrite]);

            var opStats = OpsMetering.RecordAndSnapshot(gate, node);

            // A committed sink needs no resume state, and a stale row must
            // never survive into a later pz retry. CancellationToken.None + suppress, mirroring
            // the teardown upsert's pattern: CommitAsync has already succeeded by this point, so
            // a failure or cancellation of this best-effort cleanup must never turn a committed
            // sink into a Failed node. A surviving stale row is harmless -- committed nodes are
            // never resume candidates, and cross-run seeding (TrySeedFromPriorAsync) is
            // fingerprint-guarded against exactly this kind of stale leftover.
            if (cps is not null)
            {
                try
                {
                    await SinkDeliveryLedger.ClearAsync(ctx.Duck, node.Id.Value, CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Suppressed by design: see comment above.
                }
            }

            ctx.DeliveryFailures.TryRemove(node.Id, out _);
            return new NodeResult(node.Id, node.Kind, node.Name, NodeStatus.Success, result.RowsWritten, TimeSpan.Zero,
                null, stall.ToTimings(), Ops: opStats,
                Delivery: resumedRows > 0
                    ? new DeliveryStats(SemanticsName(sink.AbortSemantics), result.RowsWritten, resumedRows)
                    : null);
        }
        finally
        {
            await session.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static string SemanticsName(AbortSemantics semantics) => semantics switch
    {
        AbortSemantics.DiscardsAll => "discards_all",
        AbortSemantics.BestEffort => "best_effort",
        AbortSemantics.None => "none",
        _ => throw new ArgumentOutOfRangeException(nameof(semantics), semantics, "unknown abort semantics"),
    };

    /// <summary><c>duplicates: latest</c>: a view over <paramref name="relation"/> that keeps, per merge
    /// key, the row with the highest <c>order_by</c> values (NULLs lowest). The pick must name one row,
    /// so it fails (PZ0542) when an <c>order_by</c> column is missing or when rows that differ tie for
    /// the top; rows that tie and are identical are the same row, so either one is that row. A temp
    /// view keyed by the node Id: it adds nothing to <c>staging.duckdb</c>, and a retried attempt
    /// replaces its own.</summary>
    private static async Task<(string? Relation, PzError? Error)> LatestPerKeyAsync(DagNode node,
        SinkOutputDef def, string relation, string keyList, RunContext ctx, CancellationToken ct)
    {
        var staged = (await StagedColumns.DescribeAsync(ctx.Duck, relation, ct).ConfigureAwait(false))
            .Select(c => c.Name).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var missing = def.Output.OrderByColumns.Where(c => !staged.Contains(c)).ToList();
        if (missing.Count > 0)
        {
            return (null, new PzError(PzErrorCode.MergeLatestAmbiguous,
                $"output '{def.Output.Name}': order_by column(s) [{string.Join(", ", missing)}] are not in the " +
                "staged input, so duplicates: latest cannot rank rows",
                def.Sink.FilePath, null,
                "name columns the pipeline selects into this output in order_by"));
        }

        var orderBy = string.Join(", ", def.Output.OrderByColumns.Select(c =>
            ArrowInterop.QuoteIdentifier(c) + " desc nulls last"));
        var tiedGroups = await ctx.Duck.ScalarAsync<long>(
            "select count(*) from (select 1 from (" +
            $"select {keyList}, pz_row, rank() over (partition by {keyList} order by {orderBy}) as pz_rank " +
            $"from (select *, t as pz_row from {relation} t)) r " +
            $"where pz_rank = 1 group by {keyList} having count(distinct pz_row) > 1) g",
            ct).ConfigureAwait(false);
        if (tiedGroups > 0)
        {
            return (null, new PzError(PzErrorCode.MergeLatestAmbiguous,
                $"output '{def.Output.Name}': in {tiedGroups} merge key group(s) on " +
                $"[{string.Join(", ", def.Output.Keys)}], rows that differ share the highest order_by values " +
                $"[{string.Join(", ", def.Output.OrderByColumns)}], so duplicates: latest names no single row",
                def.Sink.FilePath, null,
                "add a column to order_by that breaks the tie, such as a sequence number or load timestamp"));
        }

        var view = ArrowInterop.QuoteIdentifier("pz_latest_" + node.Id.Value);
        await ctx.Duck.ExecuteAsync(
            $"create or replace temp view {view} as select * from {relation} " +
            $"qualify row_number() over (partition by {keyList} order by {orderBy}) = 1",
            ct).ConfigureAwait(false);
        return (view, null);
    }

    private static void CreateParentDirectory(string path)
    {
        var dir = Path.GetDirectoryName(path);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
            // Suppressed by design: best-effort litter cleanup must never mask the original
            // COPY failure this runs alongside.
        }
    }

    /// <summary>One vectorized scan for every string column's
    /// max(length()). NULL aggregate (no rows / all-null column) => key omitted. Runtime-only:
    /// never enters the NodeId content hash.</summary>
    private static async Task<IReadOnlyDictionary<string, long>> ComputeMaxTextLengthsAsync(
        IDuckSession duck, string relation, string[] columns, CancellationToken ct)
    {
        var selects = string.Join(", ", columns.Select(
            (c, i) => $"max(length({ArrowInterop.QuoteQualified(c)}))::bigint as c{i}"));
        var result = new Dictionary<string, long>(StringComparer.Ordinal);
        await foreach (var batch in duck.QueryArrowAsync($"select {selects} from {relation}", 1 << 20, ct)
            .ConfigureAwait(false))
        {
            using (batch)
            {
                for (var i = 0; i < columns.Length; i++)
                {
                    if (batch.Column(i) is Apache.Arrow.Int64Array arr && arr.Length == 1 && arr.IsValid(0))
                    {
                        result[columns[i]] = arr.GetValue(0)!.Value;
                    }
                }
            }
        }

        return result;
    }
}

/// <summary>Maps a sink output's <c>input:</c> reference to the staging relation that backs it.
/// <c>input:</c> is always a bare pipeline name, so this is always the pipeline's staging
/// table/view as-is.</summary>
public static class StagingNames
{
    public static string ForSinkInput(string input) => $"staging.{input}";

    /// <summary>The staging table a SourceLoad node lands into — shared by both its native-scan and
    /// universal (Arrow ingest) branches so the table name is computed exactly once.</summary>
    public static string ForSourceLoad(string sourceName, string datasetName) =>
        $"staging.{StagingName.ForSourceLoad(sourceName, datasetName)}";

    /// <summary>Suffix of the side table a cdc SourceLoad lands its net-delete keys into, next to the
    /// canonical upserts table.</summary>
    public const string DeletesSuffix = "__deletes";

    public static string DeletesOf(string stagingTable) => stagingTable + DeletesSuffix;
}
