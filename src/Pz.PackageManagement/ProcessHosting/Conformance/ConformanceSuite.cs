using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Grpc.Core;
using Pz.Arrow;
using Pz.Connectors.Abstractions;
using Pz.Connectors.Protocol;
using Pz.Connectors.Protocol.V1;
using Pz.PackageManagement.Hosting;

namespace Pz.PackageManagement.ProcessHosting.Conformance;

/// <summary>What <see cref="ConformanceSuite.RunAsync"/> probes an out-of-process source direction
/// with: a dataset name plus its dataset-level options, exactly the shape a PlanRead needs. Absence
/// (no <c>read:</c> supplied) is what tells the suite this connector has nothing to probe as a source
/// -- every source-side vector reports <see cref="ConformanceOutcome.Skipped"/> rather than running
/// against a spec nobody asked for.</summary>
public sealed record ConformanceReadProbe(string Dataset, IReadOnlyDictionary<string, object?> Options);

/// <summary>The sink-direction twin of <see cref="ConformanceReadProbe"/>: an output name, write mode
/// and schema policy, plus output-level options. Absence means the suite has nothing to probe as a
/// sink.</summary>
public sealed record ConformanceWriteProbe(
    string Output, string Mode, string SchemaPolicy, IReadOnlyDictionary<string, object?> Options);

/// <summary>Everything <see cref="ConformanceSuite.RunAsync"/> needs to spawn and probe one connector
/// instance. <paramref name="Manifest"/> is optional -- a bare entrypoint path has none, and the
/// identity/capability handshake gates <c>PcpClient</c> would otherwise run against it simply do not
/// run; a package directory's manifest is passed through so those gates are exercised exactly as they
/// would be for a real restored package.</summary>
public sealed record ConformanceRequest(
    string EntrypointPath,
    string PackageName,
    ConnectorManifest? Manifest,
    string InstanceId,
    ConnectorConfig ConnectionConfig,
    ConformanceReadProbe? ReadProbe,
    ConformanceWriteProbe? WriteProbe);

public enum ConformanceOutcome
{
    Passed,
    Failed,
    Skipped,
}

/// <summary><paramref name="Detail"/> is the observed protocol fact (or skip reason), never a
/// connector config value or SQL text -- the secret/PII hygiene rule applies to conformance output
/// exactly as it does to every other user-facing surface.</summary>
public sealed record ConformanceVectorResult(string Name, ConformanceOutcome Outcome, string? Detail);

public sealed record ConformanceReport(IReadOnlyList<ConformanceVectorResult> Vectors)
{
    public bool AnyFailed => Vectors.Any(v => v.Outcome == ConformanceOutcome.Failed);
}

/// <summary>Black-box protocol conformance checks for one out-of-process connector, ported from the
/// TestKit's protocol-relevant acceptance assertions (one vector per assertion family) but run against
/// the wire itself -- raw <see cref="PcpClient.Grpc"/> calls and <see cref="DataPlane"/> connections --
/// rather than through an in-process <c>ISourceConnector</c>/<c>ISinkConnector</c>.
///
/// <para>Aggregate-all-failures: every applicable vector runs regardless of earlier failures (the error
/// philosophy binding convention), except when the handshake itself never completes -- with no
/// connected client there is nothing left to probe, so that is the one case where the report holds a
/// single "handshake" entry and nothing else.</para>
///
/// <para>Direction gating: a vector that needs a dataset to read runs only when
/// <see cref="ConformanceRequest.ReadProbe"/> was supplied; one that needs an output to write runs only
/// when <see cref="ConformanceRequest.WriteProbe"/> was. This is the practical stand-in for "Hello
/// declares a source/sink" -- PCP's <c>Hello</c> carries no direction flag, so the config-named dataset
/// itself is what proves which directions there is anything to probe.</para></summary>
public static class ConformanceSuite
{
    private static readonly TimeSpan ProbeRpcTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan PrematureCommitTimeout = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan CancellationDeadline = TimeSpan.FromSeconds(5);
    private const long ControlPlaneSizeCapBytes = 1024 * 1024;
    private const int ProbeRowCount = 5;

    /// <summary>Mirrors the TestKit's own <c>SkipIfNativeOnly</c> reason text -- "connector is
    /// INativeOnlySource: it has no universal read path for this fact to read through" -- for the wire
    /// case where the marker interface itself is unobservable and NativeOnlyRead is the substitute.</summary>
    private const string NativeOnlyReadSkipReason =
        "connector declares NativeOnlyRead: it has no universal read path for this vector to probe";

    /// <summary>Spawns the target the way a run would, with the manifest's ambient identity. Mirrors
    /// LazyProcessConnector.SpawnAsync's own per-instance naming: one socket directory per spawn, never
    /// the bare root (ConnectorProcess.Spawn does not mint this itself -- every caller that spawns more
    /// than one process under one root has to).</summary>
    private static ConnectorProcess SpawnTarget(ConformanceRequest request, string socketRootDir) =>
        ConnectorProcess.Spawn(
            request.EntrypointPath,
            Path.Combine(socketRootDir, "pcp-" + Guid.NewGuid().ToString("N")[..8]),
            request.PackageName,
            ambientIdentity: request.Manifest?.AmbientIdentity);

    public static async Task<ConformanceReport> RunAsync(
        ConformanceRequest request, string socketRootDir, CancellationToken ct)
    {
        var vectors = new List<ConformanceVectorResult>();

        var process = SpawnTarget(request, socketRootDir);

        PcpClient? client = null;
        HostChannelPump? pump = null;
        try
        {
            try
            {
                client = await PcpClient
                    .ConnectAndConfigureAsync(process, request.Manifest, request.InstanceId, request.ConnectionConfig, ct)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Nothing else in the suite can run without a live client -- spawn succeeded (an
                // entrypoint/socket-root problem is a setup failure, not a vector, and propagates past
                // this catch instead) but the handshake/Configure sequence itself did not.
                vectors.Add(new ConformanceVectorResult("handshake", ConformanceOutcome.Failed, ex.Message));
                return new ConformanceReport(vectors);
            }

            vectors.Add(RunSync("handshake", () => VerifyHandshake(client.Hello)));

            // Opened so a connector declaring GatedOperations can complete its GateAcquire/GateGrant/
            // GateComplete round trip during the vectors below instead of hanging with no host pump to
            // answer it -- SimpleGate applies no pacing/retry of its own, it only unblocks the exchange.
            pump = HostChannelPump.Start(client, process, new SimpleGate());

            // A connector declaring NativeOnlyRead has no universal read path at all -- PlanRead always
            // refuses (the wire mirror of INativeOnlySource; see the capability's own doc comment). Every
            // vector below that needs PlanRead to succeed has nothing left to probe against such a
            // connector and reports Skip instead of running straight into that refusal as a Fail.
            var nativeOnlyRead = (client.Hello.Capabilities & (long)ConnectorCapabilities.NativeOnlyRead) != 0;

            await AddVectorAsync(vectors, "schema-batch-equality", request.ReadProbe is null
                ? SkippedAsync("no read: probe supplied in --config")
                : nativeOnlyRead
                    ? SkippedAsync(NativeOnlyReadSkipReason)
                    : SchemaBatchEqualityAsync(client, process, request.ConnectionConfig, request.ReadProbe, ct));

            await AddVectorAsync(vectors, "commit-abort-session-rules", request.WriteProbe is null
                ? SkippedAsync("no write: probe supplied in --config")
                : CommitAbortSessionRulesAsync(client, process, request.ConnectionConfig, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "commit-stats-valid", request.WriteProbe is null
                ? SkippedAsync("no write: probe supplied in --config")
                : CommitStatsValidAsync(client, process, request.ConnectionConfig, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "nested-columns-write", request.WriteProbe is null
                ? SkippedAsync("no write: probe supplied in --config")
                : (client.Hello.Capabilities & (long)ConnectorCapabilities.NestedTypes) == 0
                    ? SkippedAsync("the connector does not declare NestedTypes")
                    : NestedColumnsWriteAsync(client, process, request.ConnectionConfig, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "spool-commit", request.WriteProbe is null
                ? SkippedAsync("no write: probe supplied in --config")
                : (client.Hello.Capabilities & (long)ConnectorCapabilities.SpoolWrites) == 0
                    ? SkippedAsync("the connector does not declare SpoolWrites")
                    : SpoolCommitAsync(client, process, request.ConnectionConfig, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "cancellation", request.ReadProbe is null
                ? SkippedAsync("no read: probe supplied in --config")
                : nativeOnlyRead
                    ? SkippedAsync(NativeOnlyReadSkipReason)
                    : CancellationAsync(client, process, request.ConnectionConfig, request.ReadProbe, ct));

            await AddVectorAsync(vectors, "transient-error-shape",
                TransientErrorShapeAsync(client, request.ReadProbe, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "validation-aggregation", ValidationAggregationAsync(client, ct));

            await AddVectorAsync(vectors, "partition-id-stability", request.ReadProbe is null
                ? SkippedAsync("no read: probe supplied in --config")
                : PartitionIdStabilityAsync(client, request.ReadProbe, ct));

            await AddVectorAsync(vectors, "sync-state-roundtrip", request.ReadProbe is null
                ? SkippedAsync("no read: probe supplied in --config")
                : SyncStateRoundtripAsync(client, process, request.ReadProbe, ct));

            await AddVectorAsync(vectors, "ticket-handling", request.ReadProbe is null
                ? SkippedAsync("ticket-handling requires a read: probe in --config")
                : nativeOnlyRead
                    ? SkippedAsync(NativeOnlyReadSkipReason)
                    : TicketHandlingAsync(client, process, request.ReadProbe, ct));

            await AddVectorAsync(vectors, "control-plane-message-size",
                ControlPlaneMessageSizeAsync(client, request.ReadProbe, request.WriteProbe, ct));

            await AddVectorAsync(vectors, "numeric-option-fidelity", NumericOptionFidelityAsync(client, ct));

            await AddVectorAsync(
                vectors, "exits-on-connection-loss",
                ExitsOnConnectionLossAsync(request, socketRootDir, ct));

            // Last, always: a passing run ends the process, so nothing after this can still talk to it.
            await AddVectorAsync(vectors, "clean-exit-on-shutdown", CleanExitOnShutdownAsync(client, process, ct));
        }
        finally
        {
            if (pump is not null)
            {
                await pump.DisposeAsync().ConfigureAwait(false);
            }

            // Idempotent either way: if clean-exit-on-shutdown already shut the connector down, this
            // just joins the already-exited process; if it did not run or did not pass, this is the
            // ladder that actually reaps it.
            if (client is not null)
            {
                await client.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                await process.DisposeAsync().ConfigureAwait(false);
            }
        }

        return new ConformanceReport(vectors);
    }

    // ---- vector 1: handshake discipline -------------------------------------------------------

    private static VectorVerdict VerifyHandshake(Hello hello)
    {
        if (string.IsNullOrEmpty(hello.Info.Name))
        {
            return VectorVerdict.Fail("Hello.Info.Name is empty");
        }

        if (hello.Info.ProtocolMajor != ProtocolVersion.Major)
        {
            return VectorVerdict.Fail(
                $"Hello reported protocol major {hello.Info.ProtocolMajor}, this host speaks {ProtocolVersion.Major}");
        }

        foreach (var (label, schema) in new[]
                 {
                     ("connection", hello.ConnectionConfigSchema), ("dataset", hello.DatasetConfigSchema),
                     ("output", hello.OutputConfigSchema),
                 })
        {
            if (string.IsNullOrEmpty(schema))
            {
                continue;
            }

            try
            {
                using var _ = JsonDocument.Parse(schema);
            }
            catch (JsonException ex)
            {
                return VectorVerdict.Fail($"{label} config schema is not valid JSON: {ex.Message}");
            }
        }

        return VectorVerdict.Pass(
            hello.Sdk is { Name.Length: > 0 } sdk ? $"sdk: {sdk.Name} {sdk.Version}" : null);
    }

    // ---- vector 2: schema/batch equality -------------------------------------------------------

    private static async Task<VectorVerdict> SchemaBatchEqualityAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceReadProbe probe, CancellationToken ct)
    {
        var spec = new DatasetSpec("conformance", probe.Dataset, probe.Options);
        await using var source = await new ProcessSourceConnector(client, process)
            .OpenAsync(connectionConfig, ct).ConfigureAwait(false);
        var declared = await source.GetSchemaAsync(spec, ct).ConfigureAwait(false);
        var partitions = await source.PlanReadAsync(spec, ReadHints.None, ct).ConfigureAwait(false);

        var comparedBatches = 0;
        foreach (var partition in partitions)
        {
            await foreach (var batch in partition.ReadAsync(BatchOptions.Default, ct).ConfigureAwait(false))
            {
                using (batch)
                {
                    if (CompareSchemas(declared.Schema, batch.Schema) is { } mismatch)
                    {
                        return mismatch;
                    }

                    comparedBatches++;
                }
            }
        }

        return comparedBatches > 0
            ? VectorVerdict.Pass()
            : VectorVerdict.Pass("the probe dataset produced no batches; nothing to compare against the declared schema");
    }

    /// <summary>Internal (not private) so <c>Pz.PackageManagement.Tests</c> can drive it directly with
    /// a TypeId-matching-but-structurally-different pair (e.g. `list&lt;int32&gt;` vs `list&lt;utf8&gt;`)
    /// without staging a live connector whose data-plane batches disagree with its own declared
    /// schema.</summary>
    internal static VectorVerdict? CompareSchemas(Schema declared, Schema batch)
    {
        if (declared.FieldsList.Count != batch.FieldsList.Count)
        {
            return VectorVerdict.Fail(
                $"declared schema has {declared.FieldsList.Count} field(s), a batch's schema has {batch.FieldsList.Count}");
        }

        for (var i = 0; i < declared.FieldsList.Count; i++)
        {
            if (!string.Equals(declared.FieldsList[i].Name, batch.FieldsList[i].Name, StringComparison.Ordinal))
            {
                return VectorVerdict.Fail($"field {i}: declared and batch schema disagree on field name");
            }

            // Structural, not TypeId-only: nested child types, decimal precision/scale, timestamp
            // unit/timezone, fixed-size widths and the rest of ArrowSchemaShape's contract -- a
            // TypeId-only check would pass `list<int32>` against a batch's `list<utf8>`, which
            // `pz connector test` would then wave through onto a run that DuckDB ingest refuses.
            if (!ArrowSchemaShape.SameType(declared.FieldsList[i].DataType, batch.FieldsList[i].DataType))
            {
                return VectorVerdict.Fail(
                    $"field {i}: declared type {ArrowSchemaShape.Describe(declared.FieldsList[i].DataType)} " +
                    $"!= batch type {ArrowSchemaShape.Describe(batch.FieldsList[i].DataType)}");
            }
        }

        return null;
    }

    // ---- vector 3: commit/abort session rules --------------------------------------------------

    private static async Task<VectorVerdict> CommitAbortSessionRulesAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceWriteProbe probe, CancellationToken ct)
    {
        var spec = new OutputSpec("conformance", probe.Output, probe.Mode, probe.SchemaPolicy, probe.Options);
        await using var sink = await new ProcessSinkConnector(client, process)
            .OpenAsync(connectionConfig, ct).ConfigureAwait(false);

        // (a) commit returns counts.
        var (commitSchema, commitBatch) = BuildProbeBatch();
        try
        {
            await using var session = await sink.BeginWriteAsync(spec, commitSchema, ct).ConfigureAwait(false);
            await session.WriteBatchAsync(commitBatch, ct).ConfigureAwait(false);
            var result = await session.CommitAsync(ct).ConfigureAwait(false);
            if (result.RowsWritten != ProbeRowCount)
            {
                return VectorVerdict.Fail(
                    $"commit reported {result.RowsWritten} row(s) written, the probe wrote {ProbeRowCount}");
            }
        }
        finally
        {
            commitBatch.Dispose();
        }

        // (b) abort after a write completes without throwing (DiscardsAll/BestEffort/None all promise
        // this much; verifying the destination actually discarded the rows is out of scope for a
        // generic black-box probe that has no way to read an arbitrary connector's own destination).
        var (abortSchema, abortBatch) = BuildProbeBatch();
        try
        {
            await using var session = await sink.BeginWriteAsync(spec, abortSchema, ct).ConfigureAwait(false);
            await session.WriteBatchAsync(abortBatch, ct).ConfigureAwait(false);
            await session.AbortAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return VectorVerdict.Fail($"abort after a write threw: {ex.Message}");
        }
        finally
        {
            abortBatch.Dispose();
        }

        // (c) CommitWrite before the data stream is half-closed: never opened here at all, so the
        // connector has no way to see an end-of-stream. A short deadline is the "send it early" probe --
        // a well-behaved connector must not accept the commit within it.
        var opId = ProcessSource.NewOpId();
        var (prematureSchema, _) = BuildProbeBatch();
        var beginResponse = await client.Grpc
            .BeginWriteAsync(
                new BeginWriteRequest
                {
                    OpId = opId,
                    Spec = MessageMapping.ToOutputSpecMsg(spec),
                    ArrowSchemaIpc = await MessageMapping.SerializeSchemaAsync(prematureSchema, ct).ConfigureAwait(false),
                },
                cancellationToken: ct)
            .ConfigureAwait(false);
        try
        {
            await client.Grpc
                .CommitWriteAsync(
                    new SessionRef { SessionId = beginResponse.SessionId },
                    deadline: DateTime.UtcNow.Add(PrematureCommitTimeout),
                    cancellationToken: ct)
                .ConfigureAwait(false);
            return VectorVerdict.Fail(
                "CommitWrite succeeded before the write's data stream was ever opened, let alone half-closed");
        }
        catch (RpcException)
        {
            // Expected: rejected, or the deadline above fired first -- either is "did not accept it".
        }
        finally
        {
            await TryAbortAsync(client, beginResponse.SessionId).ConfigureAwait(false);
        }

        return VectorVerdict.Pass();
    }

    // Stats on the commit response are optional; when present they merge into a fresh accumulator through
    // the same validators the host applies, so any rule firing (negative or non-finite number, bad cost
    // unit or extra name, more than eight extras) is a connector bug the host would otherwise silently drop.
    private static async Task<VectorVerdict> CommitStatsValidAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceWriteProbe probe, CancellationToken ct)
    {
        var spec = new OutputSpec("conformance", probe.Output, probe.Mode, probe.SchemaPolicy, probe.Options);
        await using var sink = await new ProcessSinkConnector(client, process)
            .OpenAsync(connectionConfig, ct).ConfigureAwait(false);

        var accumulator = new ConnectorStatsAccumulator();
        var (schema, batch) = BuildProbeBatch();
        try
        {
            using (Pz.Connectors.Abstractions.ConnectorStats.Use(accumulator))
            {
                await using var session = await sink.BeginWriteAsync(spec, schema, ct).ConfigureAwait(false);
                await session.WriteBatchAsync(batch, ct).ConfigureAwait(false);
                await session.CommitAsync(ct).ConfigureAwait(false);
            }
        }
        finally
        {
            batch.Dispose();
        }

        return accumulator.Drops == StatsDrop.None
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail($"commit reported invalid stats (rules fired: {accumulator.Drops})");
    }

    // A sink declaring NestedTypes takes list, struct and map columns (nulls at every level) on the Arrow path:
    // the engine hands it such a batch instead of refusing the write, so a crash, a protocol error or a commit that
    // miscounts is a defect. The probe's output is a real destination with its own schema, though (a table without
    // these columns, a container keyed on another column, a store whose arrays cannot hold the batch's null
    // elements), so a permanent refusal naming why is the sink working as designed and skips the vector.
    private static async Task<VectorVerdict> NestedColumnsWriteAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceWriteProbe probe, CancellationToken ct)
    {
        var spec = new OutputSpec("conformance", probe.Output, probe.Mode, probe.SchemaPolicy, probe.Options);
        var schema = new Schema(
        [
            new Field("id", Int64Type.Default, nullable: true),
            new Field("tags", new ListType(new Field("element", StringType.Default, nullable: true)), nullable: true),
            new Field("rec", new StructType([new Field("name", StringType.Default, nullable: true)]), nullable: true),
            new Field("m", new MapType(new Field("key", StringType.Default, nullable: false), new Field("value", Int64Type.Default, nullable: true)), nullable: true),
        ], null);
        var builder = new Pz.Connectors.Abstractions.Batches.ArrowBatchBuilder(schema, int.MaxValue, maxRowsPerBatch: int.MaxValue);
        builder.AppendRow([1L, new object?[] { "a", null }, new object?[] { "x" }, new Dictionary<string, object?> { ["k"] = 1L, ["z"] = null }]);
        builder.AppendRow([2L, System.Array.Empty<object?>(), new object?[] { null }, new Dictionary<string, object?>()]);
        builder.AppendRow([3L, null, null, null]);
        using var batch = builder.Flush()!;

        await using var sink = await new ProcessSinkConnector(client, process).OpenAsync(connectionConfig, ct).ConfigureAwait(false);
        WriteResult result;
        try
        {
            await using var session = await sink.BeginWriteAsync(spec, schema, ct).ConfigureAwait(false);
            await session.WriteBatchAsync(batch, ct).ConfigureAwait(false);
            result = await session.CommitAsync(ct).ConfigureAwait(false);
        }
        catch (PzConnectorException ex) when (!ex.IsTransient)
        {
            return VectorVerdict.Skip($"the write: probe's output refused the nested batch ({ex.Message})");
        }

        return result.RowsWritten == 3
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail($"committed a 3-row nested batch but reported {result.RowsWritten} rows written");
    }

    // A sink declaring SpoolWrites plans a spool for the probe output (a COPY clause and an extension, a partition
    // column only with its template) and commits an empty spool -- an empty partitioned output -- as zero rows.
    private static async Task<VectorVerdict> SpoolCommitAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceWriteProbe probe, CancellationToken ct)
    {
        var spec = new OutputSpec("conformance", probe.Output, probe.Mode, probe.SchemaPolicy, probe.Options);
        await using var sink = await new ProcessSinkConnector(client, process).OpenAsync(connectionConfig, ct).ConfigureAwait(false);
        var spooling = (ISpoolingSink)sink;
        if (!spooling.TryGetSpool(spec, out var plan))
        {
            return VectorVerdict.Skip("the connector planned no spool for the write: probe's output");
        }

        if (string.IsNullOrWhiteSpace(plan.CopyOptions) || string.IsNullOrWhiteSpace(plan.Extension))
        {
            return VectorVerdict.Fail("the spool plan has no COPY options or no file extension");
        }

        if ((plan.PartitionColumn is null) != (plan.PathTemplate is null))
        {
            return VectorVerdict.Fail("the spool plan names a partition column without a path template, or a template without a column");
        }

        var result = await spooling.CommitSpoolAsync(spec, [], ct).ConfigureAwait(false);
        return result.RowsWritten == 0
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail($"committed an empty spool but reported {result.RowsWritten} rows written");
    }

    private static async Task TryAbortAsync(PcpClient client, string sessionId)
    {
        try
        {
            await client.Grpc.AbortWriteAsync(new SessionRef { SessionId = sessionId }, cancellationToken: CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup; the vector's own verdict does not depend on this succeeding.
        }
    }

    private static (Schema Schema, RecordBatch Batch) BuildProbeBatch()
    {
        var schema = new Schema([new Field("value", Int64Type.Default, nullable: false)], null);
        var builder = new Int64Array.Builder();
        for (var i = 0; i < ProbeRowCount; i++)
        {
            builder.Append(i);
        }

        return (schema, new RecordBatch(schema, [builder.Build()], ProbeRowCount));
    }

    // ---- vector 4: cancellation within 5s -------------------------------------------------------

    private static async Task<VectorVerdict> CancellationAsync(
        PcpClient client, ConnectorProcess process, ConnectorConfig connectionConfig,
        ConformanceReadProbe probe, CancellationToken ct)
    {
        var spec = new DatasetSpec("conformance", probe.Dataset, probe.Options);
        await using var source = await new ProcessSourceConnector(client, process)
            .OpenAsync(connectionConfig, ct).ConfigureAwait(false);
        var partitions = await source.PlanReadAsync(spec, ReadHints.None, ct).ConfigureAwait(false);
        if (partitions.Count == 0)
        {
            return VectorVerdict.Pass("the probe dataset planned no partitions; nothing to cancel a read against");
        }

        using var cancel = new CancellationTokenSource();
        var readTask = Task.Run(async () =>
        {
            try
            {
                await foreach (var batch in partitions[0].ReadAsync(BatchOptions.Default, cancel.Token).ConfigureAwait(false))
                {
                    batch.Dispose();
                    // Cancel as soon as there is something to cancel mid-stream; a dataset that finishes
                    // in one batch just lets the loop end on its own, which is an equally honest way to
                    // stay inside the 5s deadline.
                    cancel.Cancel();
                }
            }
            catch (OperationCanceledException)
            {
                // Clean cancellation is the expected outcome.
            }
        }, ct);

        // Deadline, not a sleep-based assertion: whichever of the read or the 5s timer finishes first
        // decides the vector, and only the read task's own completion counts as "honored cancellation".
        var winner = await Task.WhenAny(readTask, Task.Delay(CancellationDeadline, ct)).ConfigureAwait(false);
        if (!ReferenceEquals(winner, readTask))
        {
            return VectorVerdict.Fail($"the read did not stop within {CancellationDeadline.TotalSeconds:0}s of cancellation");
        }

        await readTask.ConfigureAwait(false); // propagate any unexpected (non-cancellation) failure
        return VectorVerdict.Pass();
    }

    // ---- vector 5: transient-error shape ---------------------------------------------------------

    private static async Task<VectorVerdict> TransientErrorShapeAsync(
        PcpClient client, ConformanceReadProbe? readProbe, ConformanceWriteProbe? writeProbe, CancellationToken ct)
    {
        const string missingName = "__pz_conformance_probe_missing__";
        RpcException? failure;
        if (readProbe is not null)
        {
            var spec = new DatasetSpecMsg
            {
                Source = "conformance", Dataset = missingName, Options = MessageMapping.ToStruct(readProbe.Options),
            };
            failure = await TryCatchAsync(() => client.Grpc.GetSchemaAsync(
                new GetSchemaRequest { OpId = ProcessSource.NewOpId(), Spec = spec },
                deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)).ConfigureAwait(false);
        }
        else if (writeProbe is not null)
        {
            var (schema, _) = BuildProbeBatch();
            var spec = MessageMapping.ToOutputSpecMsg(
                new OutputSpec("conformance", missingName, writeProbe.Mode, writeProbe.SchemaPolicy, writeProbe.Options));
            var schemaIpc = await MessageMapping.SerializeSchemaAsync(schema, ct).ConfigureAwait(false);
            failure = await TryCatchAsync(() => client.Grpc.BeginWriteAsync(
                new BeginWriteRequest { OpId = ProcessSource.NewOpId(), Spec = spec, ArrowSchemaIpc = schemaIpc },
                deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)).ConfigureAwait(false);
        }
        else
        {
            return VectorVerdict.Skip("no read: or write: probe supplied in --config");
        }

        if (failure is null)
        {
            // TestKit precedent (Transient_failures_carry_is_transient): a connector that never fails
            // this probe gives the mechanism nothing to check the shape of -- this vector tested
            // nothing, so it must report Skip, not a Pass that admits it verified no trailer at all.
            return VectorVerdict.Skip(
                "connector accepted an unknown dataset/output name without an error; the pz-error-bin " +
                "trailer's shape could not be observed");
        }

        var trailer = failure.Trailers.FirstOrDefault(entry =>
            string.Equals(entry.Key, ProtocolConstants.ErrorDetailTrailerKey, StringComparison.Ordinal));
        if (trailer is null)
        {
            return VectorVerdict.Fail("connector reported a failure with no pz-error-bin trailer");
        }

        PzErrorDetail detail;
        try
        {
            detail = PzErrorDetail.Parser.ParseFrom(trailer.ValueBytes);
        }
        catch (Exception ex)
        {
            return VectorVerdict.Fail($"pz-error-bin trailer failed to parse: {ex.Message}");
        }

        return string.IsNullOrEmpty(detail.Message)
            ? VectorVerdict.Fail("pz-error-bin trailer parsed but its message was empty")
            : VectorVerdict.Pass();
    }

    private static async Task<RpcException?> TryCatchAsync<T>(Func<AsyncUnaryCall<T>> call)
    {
        try
        {
            await call().ConfigureAwait(false);
            return null;
        }
        catch (RpcException ex)
        {
            return ex;
        }
    }

    // ---- vector 6: validation aggregation --------------------------------------------------------

    private static async Task<VectorVerdict> ValidationAggregationAsync(PcpClient client, CancellationToken ct)
    {
        // Deliberately empty: whatever the connector's own required fields are, an empty config is a
        // config no real connector should consider complete. The hard requirement this checks is that
        // Validate never surfaces as an RPC status failure regardless -- aggregation, not throw-per-error.
        var request = new ValidateRequest { Config = MessageMapping.ToStruct(new Dictionary<string, object?>()) };
        ValidationResultMsg response;
        try
        {
            response = await client.Grpc
                .ValidateAsync(request, deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            return VectorVerdict.Fail($"Validate surfaced an empty config as an RPC status failure ({ex.StatusCode}) instead of an errors list");
        }

        return response.Errors.Count > 0
            ? VectorVerdict.Pass()
            : VectorVerdict.Pass("connector reported no errors for an empty config");
    }

    // ---- vector: numeric option fidelity ---------------------------------------------------------

    /// <summary>A whole number small enough that no normalization boundary (|x| &lt;= 2^53) is in
    /// play; this vector is about the double-vs-integer shape, not the boundary.</summary>
    private const long NumericOptionProbeValue = 424242;

    /// <summary>Reserved for this probe alone, and answered by the connector's SDK, never by the
    /// connector. Deliberately NOT prefixed "__pz": that prefix is the host's own bookkeeping, which a
    /// connector must never see and refuses outright.</summary>
    private const string NumericOptionProbeKey = "pz_conformance_numeric_probe";

    /// <summary>What an SDK that answers the probe says about a probe value that did not reach it as
    /// an integer -- the one reply that tells an answering SDK apart from a connector whose own
    /// Validate merely ignores (or refuses) a key it has never heard of.</summary>
    private const string NumericOptionProbeRefusal = NumericOptionProbeKey + ": not integral";

    /// <summary>protobuf's <c>Struct</c> has only <c>number</c> (a double), so an integer option must
    /// be turned back into an integer by the SDK that receives it. The SDK answers a Validate whose
    /// config is the probe key alone: no errors when the value reached it as an integer,
    /// <see cref="NumericOptionProbeRefusal"/> otherwise. 0.5 goes first -- only an SDK that answers
    /// the probe refuses it in exactly those words, so anything else is a Skip (an SDK older than the
    /// probe), never a Fail and never a Pass that proves nothing. The whole number then has to come
    /// back clean.</summary>
    private static async Task<VectorVerdict> NumericOptionFidelityAsync(PcpClient client, CancellationToken ct)
    {
        IReadOnlyList<string> integral;
        try
        {
            var fractional = await ProbeNumericOptionAsync(client, 0.5, ct).ConfigureAwait(false);
            if (fractional is not [NumericOptionProbeRefusal])
            {
                return VectorVerdict.Skip("the connector's SDK does not answer the numeric-option probe");
            }

            integral = await ProbeNumericOptionAsync(client, NumericOptionProbeValue, ct).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            return VectorVerdict.Fail(
                $"Validate surfaced the numeric-option probe as an RPC status failure ({ex.StatusCode}) instead of an errors list");
        }

        return integral.Count == 0
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail(
                $"the whole number {NumericOptionProbeValue} did not reach the connector as an integer " +
                $"({string.Join("; ", integral)})");
    }

    private static async Task<IReadOnlyList<string>> ProbeNumericOptionAsync(
        PcpClient client, object value, CancellationToken ct)
    {
        var request = new ValidateRequest
        {
            Config = MessageMapping.ToStruct(new Dictionary<string, object?> { [NumericOptionProbeKey] = value }),
        };
        var response = await client.Grpc
            .ValidateAsync(request, deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)
            .ConfigureAwait(false);
        return response.Errors;
    }

    // ---- vector 7: partition id stability ---------------------------------------------------------

    private static async Task<VectorVerdict> PartitionIdStabilityAsync(
        PcpClient client, ConformanceReadProbe probe, CancellationToken ct)
    {
        if ((client.Hello.Capabilities & (long)ConnectorCapabilities.StablePartitionIds) == 0)
        {
            return VectorVerdict.Skip("connector does not declare StablePartitionIds");
        }

        var spec = new DatasetSpecMsg { Source = "conformance", Dataset = probe.Dataset, Options = MessageMapping.ToStruct(probe.Options) };
        var first = await PlanIdsAsync(client, ProcessSource.NewOpId(), spec, ct).ConfigureAwait(false);
        var second = await PlanIdsAsync(client, ProcessSource.NewOpId(), spec, ct).ConfigureAwait(false);

        if (first.Count == 0)
        {
            return VectorVerdict.Fail("StablePartitionIds declared but PlanRead produced zero partitions");
        }

        if (first.Distinct(StringComparer.Ordinal).Count() != first.Count)
        {
            return VectorVerdict.Fail("partition ids are not unique within one plan");
        }

        return first.SequenceEqual(second, StringComparer.Ordinal)
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail("partition ids changed across two PlanRead calls for the same spec");
    }

    private static async Task<List<string>> PlanIdsAsync(PcpClient client, string opId, DatasetSpecMsg spec, CancellationToken ct) =>
        (await PlanPartitionsAsync(client, opId, spec, ct).ConfigureAwait(false)).Select(p => p.PartitionId).ToList();

    private static async Task<List<PartitionMsg>> PlanPartitionsAsync(PcpClient client, string opId, DatasetSpecMsg spec, CancellationToken ct)
    {
        var request = new PlanReadRequest { OpId = opId, Spec = spec, Hints = new ReadHintsMsg() };
        using var call = client.Grpc.PlanRead(request, cancellationToken: ct);
        var partitions = new List<PartitionMsg>();
        await foreach (var partition in call.ResponseStream.ReadAllAsync(ct).ConfigureAwait(false))
        {
            partitions.Add(partition);
        }

        return partitions;
    }

    // ---- vector: sync-state round trip ---------------------------------------------------------------

    private const string SyncStateUnimplementedDetail =
        "declares SyncState but does not implement GetNaturalReadShape/GetReadState";

    /// <summary>A connector declaring <see cref="ConnectorCapabilities.SyncState"/> must (1) resolve
    /// the probe dataset to FEED -- a FULL-shaped read is never polled for a token, so the flag would be
    /// dead; (2) offer no native scan for that same dataset, since the native tier never polls a token
    /// either; (3) plan exactly one partition flagged <c>sync_state</c>; (4) answer GetReadState with a
    /// non-empty token after a complete drain; and (5) accept that token back as
    /// <c>prior_sync_state</c> on a second PlanRead. The second plan is NOT polled before a drain:
    /// nothing in the ABI promises a candidate before a read.</summary>
    private static async Task<VectorVerdict> SyncStateRoundtripAsync(
        PcpClient client, ConnectorProcess process, ConformanceReadProbe probe, CancellationToken ct)
    {
        if ((client.Hello.Capabilities & (long)ConnectorCapabilities.SyncState) == 0)
        {
            return VectorVerdict.Skip("connector does not declare SyncState");
        }

        var spec = new DatasetSpecMsg { Source = "conformance", Dataset = probe.Dataset, Options = MessageMapping.ToStruct(probe.Options) };

        NaturalReadShapeResponse shape;
        try
        {
            shape = await client.Grpc
                .GetNaturalReadShapeAsync(new NaturalReadShapeRequest { OpId = ProcessSource.NewOpId(), Spec = spec }, cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented)
        {
            return VectorVerdict.Fail(SyncStateUnimplementedDetail);
        }

        if (shape.Shape != NaturalReadShapeResponse.Types.Shape.Feed)
        {
            return VectorVerdict.Fail("declares SyncState but reads the probe dataset as FULL, so the engine would never poll it for a token");
        }

        try
        {
            var nativeScan = await client.Grpc
                .TryNativeScanAsync(new NativeScanRequest { OpId = ProcessSource.NewOpId(), Spec = spec }, cancellationToken: ct)
                .ConfigureAwait(false);
            if (nativeScan.Found)
            {
                return VectorVerdict.Fail(
                    "declares SyncState and reads FEED but offers a native scan for this dataset -- the native tier never polls a token, so the feed would replay forever");
            }
        }
        catch (RpcException ex)
        {
            return VectorVerdict.Fail($"TryNativeScan failed with {ex.StatusCode}");
        }

        var opId = ProcessSource.NewOpId();
        var partitions = await PlanPartitionsAsync(client, opId, spec, ct).ConfigureAwait(false);
        if (partitions.Count != 1)
        {
            return VectorVerdict.Fail($"a feed read must plan exactly one partition; PlanRead produced {partitions.Count}");
        }

        if (!partitions[0].SyncState)
        {
            return VectorVerdict.Fail("the feed read's single partition is not flagged sync_state in its PartitionMsg");
        }

        var openResponse = await client.Grpc
            .OpenReadStreamAsync(
                new OpenReadRequest { OpId = opId, PartitionId = partitions[0].PartitionId, Options = new BatchOptionsMsg() },
                cancellationToken: ct)
            .ConfigureAwait(false);
        await foreach (var batch in DataPlane.ReadStreamAsync(process.DataSocketPath, openResponse.Ticket.Memory, ct).ConfigureAwait(false))
        {
            batch.Dispose();
        }

        ReadStateResponse state;
        try
        {
            state = await client.Grpc
                .GetReadStateAsync(new ReadStateRequest { OpId = opId, PartitionId = partitions[0].PartitionId }, cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unimplemented)
        {
            return VectorVerdict.Fail(SyncStateUnimplementedDetail);
        }
        catch (RpcException ex)
        {
            return VectorVerdict.Fail($"GetReadState failed with {ex.StatusCode}");
        }

        if (!state.HasToken || state.Token.Length == 0)
        {
            return VectorVerdict.Fail("GetReadState returned no token after a complete drain of a sync_state partition");
        }

        // The token is connector-owned state and may embed anything the connector chose; the replay
        // request carries it as prior_sync_state, so a rejecting connector could echo it back in an
        // RpcException's status detail -- caught below and reduced to a status code, never the raw
        // message, to keep it out of the verdict text.
        var replay = spec.Clone();
        replay.PriorSyncState = state.Token;
        List<PartitionMsg> second;
        try
        {
            second = await PlanPartitionsAsync(client, ProcessSource.NewOpId(), replay, ct).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            // Status code only: the request carried the connector's own token, and a connector that
            // rejects it may echo it in the status detail.
            return VectorVerdict.Fail($"PlanRead with the connector's own token as prior_sync_state failed with {ex.StatusCode}");
        }

        return second.Count == 1
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail($"PlanRead with the connector's own token as prior_sync_state planned {second.Count} partition(s), not one");
    }

    // ---- vector 8: ticket handling -----------------------------------------------------------------

    private static async Task<VectorVerdict> TicketHandlingAsync(
        PcpClient client, ConnectorProcess process, ConformanceReadProbe probe, CancellationToken ct)
    {
        // OpenReadStream resolves its partition against THIS op's own plan (PcpService's PlannedRead
        // lookup is keyed by op id), so PlanRead and OpenReadStream below must share the same one.
        var opId = ProcessSource.NewOpId();
        var spec = new DatasetSpecMsg { Source = "conformance", Dataset = probe.Dataset, Options = MessageMapping.ToStruct(probe.Options) };
        var partitionIds = await PlanIdsAsync(client, opId, spec, ct).ConfigureAwait(false);
        if (partitionIds.Count == 0)
        {
            return VectorVerdict.Skip("the probe dataset planned no partitions to open a read ticket against");
        }

        var openResponse = await client.Grpc
            .OpenReadStreamAsync(
                new OpenReadRequest { OpId = opId, PartitionId = partitionIds[0], Options = new BatchOptionsMsg() },
                cancellationToken: ct)
            .ConfigureAwait(false);
        var ticket = openResponse.Ticket.Memory;

        // Legitimate single use: drain it fully.
        await foreach (var batch in DataPlane.ReadStreamAsync(process.DataSocketPath, ticket, ct).ConfigureAwait(false))
        {
            batch.Dispose();
        }

        var reusedRejected = await IsTicketRejectedAsync(process.DataSocketPath, ticket, ct).ConfigureAwait(false);
        var unknownTicket = RandomNumberGenerator.GetBytes(ProtocolConstants.TicketLength);
        var unknownRejected = await IsTicketRejectedAsync(process.DataSocketPath, unknownTicket, ct).ConfigureAwait(false);

        if (!reusedRejected)
        {
            return VectorVerdict.Fail("a burned (already-used) ticket was accepted for a second data-plane connection");
        }

        return unknownRejected
            ? VectorVerdict.Pass()
            : VectorVerdict.Fail("a ticket that was never minted was accepted for a data-plane connection");
    }

    private static async Task<bool> IsTicketRejectedAsync(string dataSocketPath, ReadOnlyMemory<byte> ticket, CancellationToken ct)
    {
        try
        {
            await foreach (var batch in DataPlane.ReadStreamAsync(dataSocketPath, ticket, ct).ConfigureAwait(false))
            {
                batch.Dispose();
            }

            // A stream that yielded a schema (however empty) without a matching valid ticket is the
            // unrejected case -- DataPlane itself would have thrown ConnectorHostException otherwise.
            return false;
        }
        catch (ConnectorHostException)
        {
            return true;
        }
    }

    // ---- vector: exits when the control connection closes (no Shutdown RPC) ---------------------

    /// <summary>How long a connector may take to notice its control connection dropped and exit on its
    /// own, from the host's perspective. Not tied to the SDK's own internal orphan-exit grace (5s):
    /// only "exits without being killed" is the contract this probes, a well-behaved connector's own
    /// choice of grace period is its business, so the budget is generous (the same order of magnitude
    /// as <see cref="CleanExitOnShutdownAsync"/>'s explicit-Shutdown grace) rather than pinned to one
    /// implementation's constant.</summary>
    private static readonly TimeSpan ConnectionLossExitBudget = ProtocolConstants.ShutdownGrace * 2;

    /// <summary>Spawns and probes its own connector instance -- never the suite's shared one, since this
    /// vector destroys the only control connection it has -- and closes the control channel outright
    /// instead of sending Shutdown: what a crashed or SIGKILLed host looks like from the connector's
    /// side. A connector that only ever watches for the Shutdown RPC (never the connection itself)
    /// lingers until <see cref="ConnectorProcess"/>'s own kill ladder reaps it in the <c>finally</c>
    /// below, which this vector reports as a failure it observed, not a safety net it silently relied
    /// on.</summary>
    private static async Task<VectorVerdict> ExitsOnConnectionLossAsync(
        ConformanceRequest request, string socketRootDir, CancellationToken ct)
    {
        var process = SpawnTarget(request, socketRootDir);
        try
        {
            PcpClient client;
            try
            {
                client = await PcpClient
                    .ConnectAndConfigureAsync(process, request.Manifest, request.InstanceId, request.ConnectionConfig, ct)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return VectorVerdict.Fail(
                    $"could not open a second connection to probe connection loss: {ex.Message}");
            }

            var exited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            process.Exited += () => exited.TrySetResult();
            if (process.HasExited)
            {
                exited.TrySetResult();
            }

            // Not client.DisposeAsync(): that sends Shutdown first, which is exactly the well-behaved
            // path this vector must NOT exercise. The channel is the only thing torn down here --
            // ConnectorProcess stays this method's to reap, in the finally below either way.
            client.CloseChannelWithoutShutdown();

            var winner = await Task.WhenAny(exited.Task, Task.Delay(ConnectionLossExitBudget, ct)).ConfigureAwait(false);
            return ReferenceEquals(winner, exited.Task)
                ? VectorVerdict.Pass()
                : VectorVerdict.Fail(
                    $"connector did not exit within {ConnectionLossExitBudget.TotalSeconds:0}s of its control " +
                    "connection closing without a Shutdown RPC");
        }
        finally
        {
            // Whatever the outcome: a Pass means this is a no-op reap of an already-exited process, a
            // Fail means the connector is still alive and needs the kill ladder regardless.
            await process.DisposeAsync().ConfigureAwait(false);
        }
    }

    // ---- vector 9: clean exit on shutdown ---------------------------------------------------------

    private static async Task<VectorVerdict> CleanExitOnShutdownAsync(PcpClient client, ConnectorProcess process, CancellationToken ct)
    {
        var exited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        process.Exited += () => exited.TrySetResult();
        if (process.HasExited)
        {
            exited.TrySetResult();
        }

        // A connector that answers and exits at once can close the socket while this side's HTTP/2 client is still
        // writing a frame of its own; the client then drops the connection with the answer unread and reports
        // Unavailable. That alone is not a failure: how the process ended decides it.
        var connectionLost = false;
        try
        {
            await client.Grpc
                .ShutdownAsync(new ShutdownRequest(), deadline: DateTime.UtcNow.Add(ProtocolConstants.ShutdownGrace), cancellationToken: ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Unavailable)
        {
            connectionLost = true;
        }
        catch (RpcException ex)
        {
            return VectorVerdict.Fail($"Shutdown RPC failed: {ex.StatusCode}");
        }

        var winner = await Task.WhenAny(exited.Task, Task.Delay(ProtocolConstants.ShutdownGrace, ct)).ConfigureAwait(false);
        if (!ReferenceEquals(winner, exited.Task))
        {
            return VectorVerdict.Fail(
                $"connector did not exit within the {ProtocolConstants.ShutdownGrace.TotalSeconds:0}s shutdown grace after " +
                (connectionLost ? "the Shutdown RPC lost its connection" : "acknowledging Shutdown"));
        }

        if (!connectionLost)
        {
            return VectorVerdict.Pass();
        }

        process.SettleExitDetails();
        return JudgeLostShutdown(process.ExitCode, process.ExitDescription);
    }

    /// <summary>The verdict on a connector whose connection closed during the Shutdown RPC and whose process then
    /// ended: exit code 0 is the clean stop that was asked for, anything else is a crash.</summary>
    internal static VectorVerdict JudgeLostShutdown(int? exitCode, string? exitDescription) => exitCode == 0
        ? VectorVerdict.Pass()
        : VectorVerdict.Fail($"Shutdown RPC lost its connection and the connector did not exit cleanly ({exitDescription ?? "exit code unknown"})");

    // ---- vector 10: no data on the control plane ----------------------------------------------------

    private static async Task<VectorVerdict> ControlPlaneMessageSizeAsync(
        PcpClient client, ConformanceReadProbe? readProbe, ConformanceWriteProbe? writeProbe, CancellationToken ct)
    {
        if (OverCap("Hello", client.Hello.CalculateSize()) is { } helloOverCap)
        {
            return helloOverCap;
        }

        if (readProbe is not null)
        {
            var spec = new DatasetSpecMsg { Source = "conformance", Dataset = readProbe.Dataset, Options = MessageMapping.ToStruct(readProbe.Options) };
            var response = await client.Grpc
                .GetSchemaAsync(
                    new GetSchemaRequest { OpId = ProcessSource.NewOpId(), Spec = spec },
                    deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)
                .ConfigureAwait(false);
            return OverCap("GetSchema response", response.CalculateSize()) ?? VectorVerdict.Pass();
        }

        if (writeProbe is not null)
        {
            var (schema, _) = BuildProbeBatch();
            var spec = MessageMapping.ToOutputSpecMsg(
                new OutputSpec("conformance", writeProbe.Output, writeProbe.Mode, writeProbe.SchemaPolicy, writeProbe.Options));
            var response = await client.Grpc
                .BeginWriteAsync(
                    new BeginWriteRequest
                    {
                        OpId = ProcessSource.NewOpId(), Spec = spec,
                        ArrowSchemaIpc = await MessageMapping.SerializeSchemaAsync(schema, ct).ConfigureAwait(false),
                    },
                    deadline: DateTime.UtcNow.Add(ProbeRpcTimeout), cancellationToken: ct)
                .ConfigureAwait(false);
            await TryAbortAsync(client, response.SessionId).ConfigureAwait(false);
            return OverCap("BeginWrite response", response.CalculateSize()) ?? VectorVerdict.Pass();
        }

        return VectorVerdict.Pass("no read: or write: probe supplied in --config; only Hello was measured");
    }

    private static VectorVerdict? OverCap(string what, int size) =>
        size > ControlPlaneSizeCapBytes
            ? VectorVerdict.Fail($"{what} was {size} bytes, over the {ControlPlaneSizeCapBytes} byte control-plane sanity cap")
            : null;

    // ---- plumbing -------------------------------------------------------------------------------

    private static ConformanceVectorResult RunSync(string name, Func<VectorVerdict> body)
    {
        try
        {
            var verdict = body();
            return new ConformanceVectorResult(name, verdict.Outcome, verdict.Detail);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new ConformanceVectorResult(name, ConformanceOutcome.Failed, ex.Message);
        }
    }

    /// <summary>Runs one vector body, converting any escaping exception into a failed verdict rather
    /// than letting it abort the whole run -- aggregate-all-failures applies to a vector's own bugs
    /// exactly as it does to a genuine protocol violation.</summary>
    private static async Task AddVectorAsync(List<ConformanceVectorResult> vectors, string name, Task<VectorVerdict> body)
    {
        VectorVerdict verdict;
        try
        {
            verdict = await body.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            verdict = VectorVerdict.Fail(ex.Message);
        }

        vectors.Add(new ConformanceVectorResult(name, verdict.Outcome, verdict.Detail));
    }

    private static Task<VectorVerdict> SkippedAsync(string reason) => Task.FromResult(VectorVerdict.Skip(reason));

    /// <summary>Internal (not private): <see cref="CompareSchemas"/> returns it, and that method is
    /// internal so a test can drive it directly.</summary>
    internal readonly struct VectorVerdict(ConformanceOutcome outcome, string? detail)
    {
        public ConformanceOutcome Outcome { get; } = outcome;

        public string? Detail { get; } = detail;

        public static VectorVerdict Pass(string? detail = null) => new(ConformanceOutcome.Passed, detail);

        public static VectorVerdict Fail(string detail) => new(ConformanceOutcome.Failed, detail);

        public static VectorVerdict Skip(string reason) => new(ConformanceOutcome.Skipped, reason);
    }

    /// <summary>No pacing, no retry: just runs the operation. Enough to unblock a gated connector's
    /// GateAcquire/GateGrant/GateComplete round trip during the vectors above; the suite is not
    /// exercising the engine's real resilience policy.</summary>
    private sealed class SimpleGate : IOperationGate
    {
        public Task<T> ExecuteAsync<T>(string opLabel, bool idempotent, Func<CancellationToken, Task<T>> op, CancellationToken ct) =>
            op(ct);

        public void ReportBudget(int remaining, DateTimeOffset resetAt)
        {
        }
    }
}
