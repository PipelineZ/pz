using Apache.Arrow;
using Apache.Arrow.Types;
using Npgsql;
using Npgsql.Replication;
using Npgsql.Replication.PgOutput;
using NpgsqlTypes;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Postgres.Tests;

/// <summary>The Postgres cdc source's foundation -- prerequisites validation, pz-owned
/// replication-slot lifecycle, and the first-run snapshot -- against a dedicated
/// <c>wal_level=logical</c> container (<see cref="PostgresCdcContainerFixture"/>). The pgoutput poll
/// path (PriorSyncState != null) is covered by <see cref="PostgresCdcPollTests"/>.</summary>
[Collection("postgres-cdc")]
public sealed class PostgresCdcSnapshotTests(PostgresCdcContainerFixture fixture)
{
    private ConnectorConfig ValidConfig => new(new Dictionary<string, object?>
    {
        ["host"] = fixture.Host,
        ["port"] = fixture.Port,
        ["database"] = fixture.Database,
        ["user"] = fixture.User,
        ["password"] = fixture.Password,
    });

    // The dataset name IS the table, so one argument, not two.
    private static DatasetSpec CdcSpec(string table, string? slot = null) =>
        new("pg", table, new Dictionary<string, object?>())
        {
            ChangeCapture = true,
            ChangeCaptureSlot = slot,
            PriorSyncState = null,
        };

    [SkippableFact]
    public async Task Prereqs_missing_publication_yields_one_create_publication_line()
    {
        var table = await SeedTableAsync("cdc_prereq1");
        var spec = CdcSpec(table);

        await using var conn = await OpenAsync();
        var unmet = await PostgresCdc.ValidatePrerequisitesAsync(conn, spec, CancellationToken.None);

        var line = Assert.Single(unmet);
        Assert.Contains("CREATE PUBLICATION", line, StringComparison.Ordinal);
        Assert.Contains("pz_pg", line, StringComparison.Ordinal);
        Assert.Contains(table, line, StringComparison.Ordinal);

        // A DIFFERENT publication covering the table does NOT satisfy the prereq -- only the specific
        // publication pz names at StartReplication (pz_pg here) counts, otherwise the first run passes
        // and the poll fails.
        await CreatePublicationAsync("some_other_pub", table);
        var withForeignPub = await PostgresCdc.ValidatePrerequisitesAsync(conn, spec, CancellationToken.None);
        var foreignLine = Assert.Single(withForeignPub);
        Assert.Contains("CREATE PUBLICATION pz_pg", foreignLine, StringComparison.Ordinal);

        // with the SPECIFIC publication present + logical WAL + REPLICATION superuser -> all met
        await CreatePublicationAsync("pz_pg", table);
        var after = await PostgresCdc.ValidatePrerequisitesAsync(conn, spec, CancellationToken.None);
        Assert.Empty(after);
    }

    [SkippableFact]
    public async Task Prereqs_do_not_flag_server_version_on_pg16_container()
    {
        var table = await SeedTableAsync("cdc_prereq_ver");
        await CreatePublicationAsync("pz_pg", table);
        var spec = CdcSpec(table);

        await using var conn = await OpenAsync();
        var unmet = await PostgresCdc.ValidatePrerequisitesAsync(conn, spec, CancellationToken.None);

        Assert.Empty(unmet);
        Assert.DoesNotContain(unmet, line => line.Contains("PostgreSQL 14", StringComparison.Ordinal));
    }

    // A column list on a publication is a PG15+ feature the prerequisites must refuse.
    [SkippableFact]
    public async Task Prereqs_refuse_column_list_publication()
    {
        const string table = "cdc_prereq_collist";
        await ExecuteAsync($"drop table if exists public.{table} cascade");
        // A THIRD column ("extra") the (id, name) column list below omits -- the case the prereq must
        // catch: it would decode as null off every pgoutput tuple even though the row itself has a value.
        await ExecuteAsync(
            $"create table public.{table} (id integer primary key, name text not null, extra text not null)");
        var spec = CdcSpec(table);
        const string publication = "pz_pg";

        await ExecuteAsync($"drop publication if exists {publication}");
        await ExecuteAsync($"create publication {publication} for table public.{table} (id, name)");
        try
        {
            await using var conn = await OpenAsync();
            var unmet = await PostgresCdc.ValidatePrerequisitesAsync(conn, spec, CancellationToken.None);

            var line = Assert.Single(unmet);
            Assert.Contains("declares a column list", line, StringComparison.Ordinal);
            Assert.Contains(publication, line, StringComparison.Ordinal);
            Assert.Contains(table, line, StringComparison.Ordinal);
        }
        finally
        {
            await ExecuteAsync($"drop publication if exists {publication}");
        }
    }

    [SkippableFact]
    public async Task Read_on_unmet_prereq_throws_nontransient_with_statement()
    {
        var table = await SeedTableAsync("cdc_prereq2"); // no publication
        await DropSlotIfExistsAsync("pz_pg_cdc_prereq2ds");

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var partitions = await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None);

        var ex = await Assert.ThrowsAsync<PzConnectorException>(async () =>
        {
            await foreach (var batch in Assert.Single(partitions).ReadAsync(BatchOptions.Default, CancellationToken.None))
            {
                batch.Dispose();
            }
        });
        Assert.False(ex.IsTransient);
        Assert.Contains("CREATE PUBLICATION", ex.Message, StringComparison.Ordinal);
    }

    [SkippableFact]
    public async Task First_run_snapshot_yields_change_rows_and_key_columns()
    {
        var table = await SeedTableAsync("cdc_snap", rows: 5);
        await CreatePublicationAsync("pz_pg", table);
        await DropSlotIfExistsAsync(PostgresCdc.SlotName(CdcSpec(table)));

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var partition = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));

        var batches = new List<RecordBatch>();
        await foreach (var b in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            batches.Add(b);
        }

        try
        {
            var schema = batches[0].Schema;
            Assert.Equal("_pz_op", schema.FieldsList[0].Name);
            Assert.Equal("_pz_lsn", schema.FieldsList[1].Name);
            Assert.Equal("_pz_changed_at", schema.FieldsList[2].Name);
            Assert.Equal(ArrowTypeId.String, schema.FieldsList[0].DataType.TypeId);
            Assert.Equal(ArrowTypeId.String, schema.FieldsList[1].DataType.TypeId);
            Assert.Equal(ArrowTypeId.Timestamp, schema.FieldsList[2].DataType.TypeId);
            Assert.Equal("id", schema.FieldsList[3].Name);
            Assert.Equal("name", schema.FieldsList[4].Name);

            var rows = 0;
            foreach (var b in batches)
            {
                var op = (StringArray)b.Column(0);
                var lsn = (StringArray)b.Column(1);
                var changedAt = b.Column(2);
                for (var i = 0; i < b.Length; i++)
                {
                    Assert.Equal("insert", op.GetString(i));
                    Assert.Equal("0000000000000000-000000000", lsn.GetString(i));
                    Assert.True(changedAt.IsNull(i));
                    rows++;
                }
            }

            Assert.Equal(5, rows);
        }
        finally
        {
            foreach (var b in batches)
            {
                b.Dispose();
            }
        }

        // Key columns == primary key, discovered post-read.
        var keyPartition = Assert.IsAssignableFrom<IChangeCapturePartition>(partition);
        Assert.True(keyPartition.TryGetChangeKeyColumns(out var keys));
        Assert.Equal(["id"], keys);

        // sync-state candidate == the consistent point (== confirmed_flush_lsn) in canonical form, bound to the slot
        var syncPartition = Assert.IsAssignableFrom<ISyncStatePartition>(partition);
        Assert.True(syncPartition.TryGetSyncStateCandidate(out var candidate));
        Assert.NotNull(candidate);
        var slotName = PostgresCdc.SlotName(CdcSpec(table));
        Assert.Matches("^[0-9A-F]{16}@" + slotName + "#tl1\\.0{16}\\.[0-9]+$", candidate);
        var flush = await ConfirmedFlushAsync(slotName);
        Assert.Equal(PostgresCdc.FormatToken(NpgsqlLogSequenceNumber.Parse(flush), slotName, fixture.Origin), candidate);
    }

    [SkippableFact]
    public async Task Slot_conflict_and_full_refresh_recreate()
    {
        var table = await SeedTableAsync("cdc_conflict", rows: 3);
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);

        // a slot with a DIFFERENT plugin -> conflict
        await CreateLogicalSlotAsync(slot, "test_decoding");

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var partition = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));

        var ex = await Assert.ThrowsAsync<PzConnectorException>(async () =>
        {
            await foreach (var b in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
            {
                b.Dispose();
            }
        });
        Assert.False(ex.IsTransient);
        Assert.Contains("slot conflict", ex.Message, StringComparison.Ordinal);
        Assert.Contains(slot, ex.Message, StringComparison.Ordinal);
        Assert.Contains("pz cdc drop", ex.Message, StringComparison.Ordinal);

        await DropSlotIfExistsAsync(slot);

        // an existing pgoutput slot + a first run with no token -> refused, the slot untouched: it may be
        // another state store's, and dropping it would lose that reader's changes
        await CreateLogicalSlotAsync(slot, "pgoutput");
        var flushBefore = await ConfirmedFlushAsync(slot);
        var partition2 = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));
        var refused = await Assert.ThrowsAsync<PzConnectorException>(async () =>
        {
            await foreach (var b in partition2.ReadAsync(BatchOptions.Default, CancellationToken.None))
            {
                b.Dispose();
            }
        });
        Assert.False(refused.IsTransient);
        Assert.Contains($"replication slot '{slot}' already exists", refused.Message, StringComparison.Ordinal);
        Assert.Contains("no position for 'pg." + table + "'", refused.Message, StringComparison.Ordinal);
        Assert.Contains("sync.slot", refused.Message, StringComparison.Ordinal);
        Assert.Contains("pz cdc drop --force pg." + table, refused.Message, StringComparison.Ordinal);
        Assert.Equal(flushBefore, await ConfirmedFlushAsync(slot));

        // the same slot + a full refresh that discarded this store's token -> dropped and recreated, fresh snapshot
        var discarded = CdcSpec(table) with
        {
            DiscardedSyncState = PostgresCdc.FormatToken(NpgsqlLogSequenceNumber.Parse(flushBefore), slot, fixture.Origin),
        };
        var partition3 = Assert.Single(await source.PlanReadAsync(discarded, ReadHints.None, CancellationToken.None));
        var count = 0;
        await foreach (var b in partition3.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            count += b.Length;
            b.Dispose();
        }

        Assert.Equal(3, count);
        Assert.True(partition3 is ISyncStatePartition sync && sync.TryGetSyncStateCandidate(out var token) &&
            token == PostgresCdc.FormatToken(NpgsqlLogSequenceNumber.Parse(await ConfirmedFlushAsync(slot)), slot, fixture.Origin));
    }

    [SkippableFact]
    public async Task A_snapshot_that_does_not_read_to_the_end_drops_the_slot_it_created()
    {
        var table = await SeedTableAsync("cdc_abandoned", rows: 5000);
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var partition = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));

        // Small batches, and stop after the first: the slot exists by then, and no token will ever record it.
        await foreach (var b in partition.ReadAsync(new BatchOptions(4096), CancellationToken.None))
        {
            b.Dispose();
            break;
        }

        Assert.False(await SlotExistsAsync(slot));

        // so the next first run is not refused
        var again = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));
        var count = 0;
        await foreach (var b in again.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            count += b.Length;
            b.Dispose();
        }

        Assert.Equal(5000, count);
        Assert.True(await SlotExistsAsync(slot));
        await DropSlotIfExistsAsync(slot);
    }

    /// <summary>One run, two attempts on one connector: attempt 1 stops part-way while another session holds the
    /// slot active, so the drop it makes cannot finish, and it keeps reporting the slot's token (which the engine
    /// records, so the run's cleanup drops the slot if nothing else does). Attempt 2 finds that slot and, since
    /// this connector created it in this run, recreates it instead of refusing it as another store's.</summary>
    [SkippableFact]
    public async Task A_retry_in_the_same_run_recreates_the_slot_an_earlier_attempt_could_not_drop()
    {
        var table = await SeedTableAsync("cdc_retry_own", rows: 5000);
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);

        var attempt1 = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));
        using var release = new CancellationTokenSource();
        Task? holding = null;
        await foreach (var b in attempt1.ReadAsync(new BatchOptions(4096), CancellationToken.None))
        {
            b.Dispose();
            holding = HoldSlotAsync(slot, release.Token);
            await WaitUntilAsync(() => SlotActiveAsync(slot));
            break; // the attempt's drop now waits on the holder until its own deadline, and gives up
        }

        Assert.True(await SlotExistsAsync(slot));
        Assert.True(((ISyncStatePartition)attempt1).TryGetSyncStateCandidate(out var leftBehind));
        Assert.NotNull(leftBehind);

        await release.CancelAsync();
        await holding!;
        await WaitUntilAsync(async () => !await SlotActiveAsync(slot));

        var attempt2 = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));
        var count = 0;
        await foreach (var b in attempt2.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            count += b.Length;
            b.Dispose();
        }

        Assert.Equal(5000, count);
        Assert.True(((ISyncStatePartition)attempt2).TryGetSyncStateCandidate(out var token));
        Assert.NotEqual(leftBehind, token);
        Assert.Equal(PostgresCdc.FormatToken(NpgsqlLogSequenceNumber.Parse(await ConfirmedFlushAsync(slot)), slot, fixture.Origin), token);
        await DropSlotIfExistsAsync(slot);
    }

    /// <summary>A cancel before the snapshot's first row leaves no slot: here it lands while the slot's creation
    /// waits on another session's open transaction. (Each later pre-row step, importing the snapshot and opening
    /// the snapshot query, drops the slot it created on a cancel as well.)</summary>
    [SkippableFact]
    public async Task A_cancel_before_the_first_row_leaves_no_slot()
    {
        var table = await SeedTableAsync("cdc_cancel_early");
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);

        // An open transaction holding a transaction id: a new logical slot waits for it to end.
        await using var blocker = await OpenAsync();
        await using var blockerTx = await blocker.BeginTransactionAsync();
        await using (var write = new NpgsqlCommand($"insert into public.{table} (id, name) values (99, 'open')",
            blocker, blockerTx))
        {
            await write.ExecuteNonQueryAsync();
        }

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var partition = Assert.Single(await source.PlanReadAsync(CdcSpec(table), ReadHints.None, CancellationToken.None));
        using var cancel = new CancellationTokenSource();
        var read = Task.Run(async () =>
        {
            await foreach (var b in partition.ReadAsync(BatchOptions.Default, cancel.Token))
            {
                b.Dispose();
            }
        });

        await WaitUntilAsync(SlotCreationWaitsAsync);
        await cancel.CancelAsync();
        Assert.NotNull(await Record.ExceptionAsync(() => read));
        await blockerTx.RollbackAsync();

        await WaitUntilAsync(async () => !await SlotExistsAsync(slot));
        Assert.False(((ISyncStatePartition)partition).TryGetSyncStateCandidate(out _));
    }

    /// <summary>A full refresh whose discarded token was read from another slot (`sync.slot` changed since) does
    /// not own the slot the dataset now names: an existing one is refused like a first run's, untouched.</summary>
    [SkippableFact]
    public async Task A_full_refresh_refuses_a_slot_its_discarded_token_was_not_read_from()
    {
        var table = await SeedTableAsync("cdc_refresh_other");
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);
        await CreateLogicalSlotAsync(slot, "pgoutput");
        var flushBefore = await ConfirmedFlushAsync(slot);

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var spec = CdcSpec(table) with
        {
            DiscardedSyncState = PostgresCdc.FormatToken(NpgsqlLogSequenceNumber.Parse(flushBefore), "pz_some_other_slot", fixture.Origin),
        };
        var refused = await Assert.ThrowsAsync<PzConnectorException>(() => ReadAllAsync(source, spec));

        Assert.False(refused.IsTransient);
        Assert.Contains($"replication slot '{slot}' already exists", refused.Message, StringComparison.Ordinal);
        Assert.Contains("was read from replication slot 'pz_some_other_slot'", refused.Message, StringComparison.Ordinal);
        Assert.Contains("sync.slot", refused.Message, StringComparison.Ordinal);
        Assert.Contains("pz cdc drop --force pg." + table, refused.Message, StringComparison.Ordinal);
        Assert.Equal(flushBefore, await ConfirmedFlushAsync(slot));
        await DropSlotIfExistsAsync(slot);
    }

    /// <summary>A token stored before tokens named their slot is taken as this slot's, as before, but not when
    /// the slot was confirmed past it: another reader consumes the slot, and recreating it would lose that
    /// reader's changes. At or behind the token, the slot is recreated.</summary>
    [SkippableFact]
    public async Task A_full_refresh_with_a_bare_lsn_token_refuses_a_slot_confirmed_past_it()
    {
        var table = await SeedTableAsync("cdc_refresh_legacy");
        await CreatePublicationAsync("pz_pg", table);
        var slot = PostgresCdc.SlotName(CdcSpec(table));
        await DropSlotIfExistsAsync(slot);
        await CreateLogicalSlotAsync(slot, "pgoutput");
        var legacyToken = PostgresCdc.FormatLsn(NpgsqlLogSequenceNumber.Parse(await ConfirmedFlushAsync(slot)));

        // another reader consumes the slot past the token (retried until the commit's WAL is flushed and readable)
        await ExecuteAsync($"insert into public.{table} (id, name) values (3, 'three')");
        await WaitUntilAsync(async () =>
        {
            await ExecuteAsync($"select count(*) from pg_logical_slot_get_binary_changes('{slot}', null, null, " +
                "'proto_version', '1', 'publication_names', 'pz_pg')");
            return NpgsqlLogSequenceNumber.Parse(await ConfirmedFlushAsync(slot)) > PostgresCdc.ParseLsn(legacyToken);
        });
        var advanced = await ConfirmedFlushAsync(slot);

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var refused = await Assert.ThrowsAsync<PzConnectorException>(
            () => ReadAllAsync(source, CdcSpec(table) with { DiscardedSyncState = legacyToken }));

        Assert.False(refused.IsTransient);
        Assert.Contains($"replication slot '{slot}' was confirmed past this state store's position", refused.Message,
            StringComparison.Ordinal);
        Assert.True(refused.Message.IndexOf("sync.slot", StringComparison.Ordinal) <
            refused.Message.IndexOf("--full-refresh", StringComparison.Ordinal));
        Assert.Equal(advanced, await ConfirmedFlushAsync(slot));

        var current = PostgresCdc.FormatLsn(NpgsqlLogSequenceNumber.Parse(advanced));
        Assert.Equal(3, await ReadAllAsync(source, CdcSpec(table) with { DiscardedSyncState = current }));
        await DropSlotIfExistsAsync(slot);
    }

    [SkippableFact]
    public async Task GetSchema_prepends_pz_fields()
    {
        var table = await SeedTableAsync("cdc_schema");

        ISourceConnector connector = new PostgresConnector();
        await using var source = await connector.OpenAsync(ValidConfig, CancellationToken.None);
        var schema = await source.GetSchemaAsync(CdcSpec(table), CancellationToken.None);

        Assert.Equal("_pz_op", schema.Schema.FieldsList[0].Name);
        Assert.Equal("_pz_lsn", schema.Schema.FieldsList[1].Name);
        Assert.Equal("_pz_changed_at", schema.Schema.FieldsList[2].Name);
        Assert.Equal("id", schema.Schema.FieldsList[3].Name);
        Assert.Equal("name", schema.Schema.FieldsList[4].Name);
        Assert.Equal(5, schema.Schema.FieldsList.Count);
    }

    // ---- helpers ----

    private async Task<NpgsqlConnection> OpenAsync()
    {
        var conn = new NpgsqlConnection(fixture.ConnectionString);
        await conn.OpenAsync().ConfigureAwait(false);
        return conn;
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var conn = await OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    private async Task<string> SeedTableAsync(string table, int rows = 2)
    {
        await ExecuteAsync($"drop table if exists public.{table} cascade");
        await ExecuteAsync($"create table public.{table} (id integer primary key, name text not null)");
        await ExecuteAsync(
            $"insert into public.{table} (id, name) select i, 'row-' || i from generate_series(1, {rows}) i");
        return table;
    }

    private async Task CreatePublicationAsync(string publication, string table)
    {
        await ExecuteAsync($"drop publication if exists {publication}");
        await ExecuteAsync($"create publication {publication} for table public.{table}");
    }

    private async Task CreateLogicalSlotAsync(string slot, string plugin) =>
        await ExecuteAsync($"select pg_create_logical_replication_slot('{slot}', '{plugin}')");

    private async Task DropSlotIfExistsAsync(string slot) =>
        await ExecuteAsync(
            $"select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = '{slot}'");

    private static async Task<int> ReadAllAsync(ISource source, DatasetSpec spec)
    {
        var partition = Assert.Single(await source.PlanReadAsync(spec, ReadHints.None, CancellationToken.None));
        var count = 0;
        await foreach (var b in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            count += b.Length;
            b.Dispose();
        }

        return count;
    }

    // Holds the slot active over a replication connection until released, as a second reader would: a drop
    // with WAIT waits on it.
    private async Task HoldSlotAsync(string slot, CancellationToken release)
    {
        await using var holder = new LogicalReplicationConnection(fixture.ConnectionString);
        await holder.Open();
        try
        {
            await foreach (var _ in holder.StartReplication(new PgOutputReplicationSlot(slot),
                new PgOutputReplicationOptions("pz_pg", PgOutputProtocolVersion.V1), release))
            {
            }
        }
        catch (OperationCanceledException)
        {
            // released
        }
        catch (NpgsqlException) when (release.IsCancellationRequested)
        {
            // released mid-message
        }
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "condition not reached in 30 s");
            await Task.Delay(100);
        }
    }

    private async Task<bool> SlotActiveAsync(string slot)
    {
        await using var conn = await OpenAsync();
        await using var cmd = new NpgsqlCommand("select active from pg_replication_slots where slot_name = @name", conn);
        cmd.Parameters.AddWithValue("name", slot);
        return await cmd.ExecuteScalarAsync() is true;
    }

    private async Task<bool> SlotCreationWaitsAsync()
    {
        await using var conn = await OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "select count(*) from pg_stat_activity where backend_type = 'walsender' and wait_event_type = 'Lock'", conn);
        return (long)(await cmd.ExecuteScalarAsync())! > 0;
    }

    private async Task<bool> SlotExistsAsync(string slot)
    {
        await using var conn = await OpenAsync();
        await using var cmd = new NpgsqlCommand("select count(*) from pg_replication_slots where slot_name = @name", conn);
        cmd.Parameters.AddWithValue("name", slot);
        return (long)(await cmd.ExecuteScalarAsync().ConfigureAwait(false))! == 1;
    }

    private async Task<string> ConfirmedFlushAsync(string slot)
    {
        await using var conn = await OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = @name", conn);
        cmd.Parameters.AddWithValue("name", slot);
        return (string)(await cmd.ExecuteScalarAsync().ConfigureAwait(false))!;
    }
}

/// <summary>Slot/publication naming and LSN formatting are pure functions -- no container, no fixture,
/// so these run (not skip) on a docker-less machine.</summary>
public sealed class PostgresCdcNamingTests
{
    private static DatasetSpec CdcSpec(string table, string? slot = null) =>
        new("pg", table, new Dictionary<string, object?>())
        {
            ChangeCapture = true,
            ChangeCaptureSlot = slot,
            PriorSyncState = null,
        };

    [Fact]
    public void Slot_name_defaults_and_override()
    {
        // default: pz_{source}_{dataset} lowercased, non-[a-z0-9_] -> '_'
        Assert.Equal("pz_pg_my_orders", PostgresCdc.SlotName(CdcSpec("My-Orders")));
        // spec.ChangeCaptureSlot overrides verbatim
        Assert.Equal("custom_slot", PostgresCdc.SlotName(CdcSpec("orders", slot: "custom_slot")));
        // default publication: pz_{source} sanitized
        Assert.Equal("pz_my_src", PostgresCdc.PublicationName(
            new DatasetSpec("My.Src", "orders", new Dictionary<string, object?>())));
    }

    [Fact]
    public void Tokens_name_their_slot_and_a_bare_lsn_reads_as_slot_unknown()
    {
        var lsn = (NpgsqlLogSequenceNumber)0x016B_3C48UL;
        var tl1 = new CdcOrigin(7461923880533426214, CdcTimeline.Initial);
        var tl2 = new CdcOrigin(7461923880533426214, new CdcTimeline(2, (NpgsqlLogSequenceNumber)0x0194_B850UL));
        Assert.Equal("00000000016B3C48@pz_pg_orders#tl1.0000000000000000.7461923880533426214",
            PostgresCdc.FormatToken(lsn, "pz_pg_orders", tl1));
        Assert.Equal("00000000016B3C48@pz_pg_orders#tl2.000000000194B850.7461923880533426214",
            PostgresCdc.FormatToken(lsn, "pz_pg_orders", tl2));
        Assert.Equal((lsn, (string?)"pz_pg_orders", (CdcOrigin?)tl2),
            PostgresCdc.ParseToken("00000000016B3C48@pz_pg_orders#tl2.000000000194B850.7461923880533426214"));
        // Unreleased builds' `#end`, pz 0.23.0's form, and the form before tokens named their slot: no origin.
        Assert.Equal((lsn, (string?)"pz_pg_orders", (CdcOrigin?)null), PostgresCdc.ParseToken("00000000016B3C48@pz_pg_orders#end"));
        Assert.Equal((lsn, (string?)"pz_pg_orders", (CdcOrigin?)null), PostgresCdc.ParseToken("00000000016B3C48@pz_pg_orders"));
        Assert.Equal((lsn, (string?)null, (CdcOrigin?)null), PostgresCdc.ParseToken("00000000016B3C48"));
        // A suffix this pz does not know, or a malformed origin, stays in the slot, so no slot matches it.
        foreach (var suffix in new[]
        {
            "#v9", "#tl2.194B850.7", "#tl0.0000000000000000.7", "#tl2.000000000194b850.7", "#tl2.000000000194B850",
            "#tl2.000000000194B850.x", "#tl2.000000000194B850.7.1",
        })
        {
            Assert.Equal("pz_pg_orders" + suffix, PostgresCdc.ParseToken("00000000016B3C48@pz_pg_orders" + suffix).Slot);
        }
    }

    [Fact]
    public void Lsn_canonical_forms_are_exact()
    {
        var lsn = (NpgsqlLogSequenceNumber)0x016B_3C48UL;
        Assert.Equal("00000000016B3C48", PostgresCdc.FormatLsn(lsn));
        Assert.Equal(lsn, PostgresCdc.ParseLsn("00000000016B3C48"));
        Assert.Equal("00000000016B3C48", PostgresCdc.FormatLsn(PostgresCdc.ParseLsn("00000000016B3C48")));
    }
}
