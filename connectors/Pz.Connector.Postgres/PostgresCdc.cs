using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Npgsql;
using NpgsqlTypes;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Postgres;

/// <summary>Pure helpers + admin queries shared by the Postgres cdc source
/// (<see cref="PostgresCdcPartition"/>) and `pz cdc status`/`drop`. Holds the
/// canonical vocabulary the poll path and the engine depend on EXACTLY: the LSN string form
/// (<c>{(ulong)lsn:X16}</c>, 16 uppercase hex), the default slot/publication names, and the
/// server-side prerequisite checks. No connection config or SQL text ever appears in the messages this
/// class raises; prerequisite/conflict messages carry the exact remediation statement as their payload
/// so the operator can copy-paste the fix.</summary>
internal static class PostgresCdc
{
    private const int MaxIdentifier = 63; // postgres identifier limit (NAMEDATALEN - 1)

    /// <summary>The default replication slot name for a dataset: <c>pz_{source}_{dataset}</c> sanitized,
    /// unless the dataset declares an explicit <see cref="DatasetSpec.ChangeCaptureSlot"/> (used verbatim).</summary>
    public static string SlotName(DatasetSpec spec) =>
        spec.ChangeCaptureSlot is { Length: > 0 } explicitSlot
            ? explicitSlot
            : Sanitize($"pz_{spec.Source}_{spec.Dataset}");

    /// <summary>The publication the prerequisite remediation names: the dataset's <c>publication:</c>
    /// option if set, else <c>pz_{source}</c> sanitized.</summary>
    public static string PublicationName(DatasetSpec spec) =>
        spec.Options.TryGetValue("publication", out var p) && p?.ToString() is { Length: > 0 } explicitPub
            ? explicitPub
            : Sanitize($"pz_{spec.Source}");

    // Lowercase, fold every non-[a-z0-9_] to '_', cap at the postgres identifier limit -- the shared
    // canonical derivation the admin path and the engine both reproduce.
    private static string Sanitize(string raw)
    {
        var lower = raw.ToLowerInvariant();
        var sb = new StringBuilder(lower.Length);
        foreach (var c in lower)
        {
            sb.Append(c is (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_' ? c : '_');
        }

        var s = sb.ToString();
        return s.Length <= MaxIdentifier ? s : s[..MaxIdentifier];
    }

    /// <summary>Canonical LSN string form: 16 uppercase hex digits of the raw 64-bit WAL position. This
    /// is the sync token form (a bare 16-hex commit LSN) that the engine stores and replays.</summary>
    public static string FormatLsn(NpgsqlLogSequenceNumber lsn) =>
        ((ulong)lsn).ToString("X16", CultureInfo.InvariantCulture);

    /// <summary>Inverse of <see cref="FormatLsn"/>: parses the 16-hex form back to an LSN. (Not
    /// <see cref="NpgsqlLogSequenceNumber.Parse"/>, which expects postgres's <c>X/X</c> text form, not
    /// the bare 16-hex canonical form pz stores.)</summary>
    public static NpgsqlLogSequenceNumber ParseLsn(string x16) =>
        (NpgsqlLogSequenceNumber)ulong.Parse(x16, NumberStyles.HexNumber, CultureInfo.InvariantCulture);

    /// <summary>Marks a token whose LSN is where the next poll starts: the END of the last delivered transaction
    /// (or the snapshot's consistent point), so streaming from it delivers each change once. Tokens written by pz
    /// 0.23.0 and earlier have no marker and hold the START of the last delivered transaction's commit record,
    /// which re-delivers that one transaction on the first poll after the upgrade. pz 0.23.0 reads the marker as
    /// part of the slot name and refuses the token before reading anything, so an older pz never stores a
    /// position behind one this pz confirmed. (A slot name allows only lower-case letters, digits and '_'.)</summary>
    public const string EndMarker = "#end";

    /// <summary>The sync token pz stores for a cdc dataset: the LSN (<see cref="FormatLsn"/>), the replication
    /// slot it was read from and <see cref="EndMarker"/>, <c>{lsn}@{slot}#end</c>. Binding the slot means a
    /// token is never taken to own whatever slot <c>sync.slot</c> names later. (A slot name never contains '@'
    /// or '#'.)</summary>
    public static string FormatToken(NpgsqlLogSequenceNumber lsn, string slotName) =>
        $"{FormatLsn(lsn)}@{slotName}{EndMarker}";

    /// <summary>Inverse of <see cref="FormatToken"/>; also reads the older forms. A token stored before tokens
    /// named their slot is the bare LSN, and reads with a null slot ("slot unknown"); <c>{lsn}@{slot}</c> is
    /// pz 0.23.0's form. Any other suffix (a newer pz's format) stays in the slot, so no slot matches it.</summary>
    public static (NpgsqlLogSequenceNumber Lsn, string? Slot) ParseToken(string token)
    {
        var at = token.IndexOf('@', StringComparison.Ordinal);
        if (at < 0) return (ParseLsn(token), null);
        var slot = token[(at + 1)..];
        return (ParseLsn(token[..at]), slot.EndsWith(EndMarker, StringComparison.Ordinal) ? slot[..^EndMarker.Length] : slot);
    }

    /// <summary>The cdc entity's schema and table, from the dataset NAME -- schema defaults to
    /// <c>public</c> for an unqualified name.</summary>
    public static (string Schema, string Table) SchemaAndTable(DatasetSpec spec) =>
        PgDdl.SplitEntity(spec.Dataset);

    /// <summary>The plain-SQL snapshot projection: the three change-row header columns
    /// (<c>_pz_op='insert'</c>, the all-zeros <c>_pz_lsn</c>, null <c>_pz_changed_at</c>) prepended to
    /// the table's own columns, read through the regular <see cref="Batches.DataReaderSource"/> path.</summary>
    public static string SnapshotSelect(string schema, string table) =>
        "select cast('insert' as text) as _pz_op, " +
        "cast('0000000000000000-000000000' as text) as _pz_lsn, " +
        "cast(null as timestamptz) as _pz_changed_at, " +
        $"t.* from {PgDdl.Quote(schema)}.{PgDdl.Quote(table)} t";

    /// <summary>Runs the online prerequisite checks (regular connection) for a cdc dataset and returns
    /// one remediation statement per UNMET prerequisite (empty = all met). Aggregates every check so the
    /// caller can raise a single actionable error naming all of them at once.</summary>
    public static async Task<IReadOnlyList<string>> ValidatePrerequisitesAsync(
        NpgsqlConnection conn, DatasetSpec spec, CancellationToken ct)
    {
        var (schema, table) = SchemaAndTable(spec);
        var unmet = new List<string>();

        // pgoutput binary mode (PostgresCdcPartition's StartReplication binary: true) is a PostgreSQL 14+
        // feature. On 12/13 the first-run snapshot succeeds regardless (it never touches replication), so
        // without this check the failure only surfaces later, at the poll, with a misleading
        // publication-remediation message.
        var versionNum = Convert.ToInt32(
            (await ScalarAsync(conn, "select current_setting('server_version_num')::int", ct).ConfigureAwait(false))!,
            CultureInfo.InvariantCulture);
        if (versionNum < 140000)
        {
            unmet.Add(
                "PostgreSQL 14 or newer is required for cdc datasets (pgoutput binary mode); " +
                $"server reports {versionNum}");
        }

        var walLevel = (string?)await ScalarAsync(conn, "show wal_level", ct).ConfigureAwait(false);
        if (!string.Equals(walLevel, "logical", StringComparison.Ordinal))
        {
            unmet.Add("ALTER SYSTEM SET wal_level = logical; -- then restart postgres");
        }

        var hasReplication = await ScalarAsync(
            conn, "select rolreplication or rolsuper from pg_roles where rolname = current_user", ct)
            .ConfigureAwait(false) is bool rep && rep;
        if (!hasReplication)
        {
            var currentUser = (string)(await ScalarAsync(conn, "select current_user", ct).ConfigureAwait(false))!;
            unmet.Add($"ALTER ROLE {currentUser} REPLICATION;");
        }

        // The SPECIFIC publication pz will stream off (PublicationName(spec)) must exist AND cover the
        // table -- either as a FOR ALL TABLES publication (puballtables) or by explicit membership. Any
        // OTHER publication covering the table is deliberately NOT sufficient: the poll path names this one
        // publication at StartReplication, so accepting a different one at prereq time would pass the first
        // run and then fail the poll.
        await using (var cmd = new NpgsqlCommand(
            """
            select exists (
                select 1 from pg_publication p
                where p.pubname = @pub
                  and (p.puballtables
                       or exists (
                           select 1 from pg_publication_tables t
                           where t.pubname = p.pubname and t.schemaname = @schema and t.tablename = @table))
            )
            """,
            conn))
        {
            cmd.Parameters.AddWithValue("pub", PublicationName(spec));
            cmd.Parameters.AddWithValue("schema", schema);
            cmd.Parameters.AddWithValue("table", table);
            var covered = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) is bool cov && cov;
            if (!covered)
            {
                unmet.Add(
                    $"CREATE PUBLICATION {PublicationName(spec)} FOR TABLE " +
                    $"{PgDdl.Quote(schema)}.{PgDdl.Quote(table)};");
            }
            else if (versionNum >= 150000)
            {
                // pg_publication_tables.attnames (PG15+ only, hence the version gate) is non-null exactly
                // when the publication was created/altered with a column list (FOR TABLE t (id, name)).
                // Columns it omits never appear in the pgoutput tuple at all -- PostgresCdcPartition decodes
                // them as null -- and a merge would then overwrite real data with those nulls. A column list
                // that happens to name every column still trips this: it is not the "no column list" state
                // the covered-columns comparison below intentionally treats as equivalent to it.
                var attnames = await ScalarAsync(
                    conn,
                    """
                    select t.attnames from pg_publication_tables t
                    where t.pubname = @pub and t.schemaname = @schema and t.tablename = @table
                    """,
                    ct, ("pub", PublicationName(spec)), ("schema", schema), ("table", table)) as string[];

                if (attnames is not null)
                {
                    var allColumns = await ScalarArrayAsync(
                        conn,
                        "select array_agg(column_name::text) from information_schema.columns " +
                        "where table_schema = @schema and table_name = @table",
                        ct, ("schema", schema), ("table", table)).ConfigureAwait(false);
                    if (!allColumns.All(c => attnames.Contains(c, StringComparer.Ordinal)))
                    {
                        unmet.Add(
                            $"publication {PublicationName(spec)} declares a column list for " +
                            $"{PgDdl.Quote(schema)}.{PgDdl.Quote(table)}; cdc requires all columns -- " +
                            "recreate it without a column list");
                    }
                }
            }
        }

        return unmet;
    }

    /// <summary>Discovers the change-key columns for a table: the replica-identity index's columns
    /// (<c>indisreplident</c>) in index order, falling back to the primary key (<c>indisprimary</c>).
    /// Empty when neither exists (the caller then reports no keys).</summary>
    public static async Task<IReadOnlyList<string>> DiscoverKeyColumnsAsync(
        NpgsqlConnection conn, string schema, string table, CancellationToken ct)
    {
        var replident = await KeyColumnsForAsync(conn, schema, table, "indisreplident", ct).ConfigureAwait(false);
        return replident.Count > 0
            ? replident
            : await KeyColumnsForAsync(conn, schema, table, "indisprimary", ct).ConfigureAwait(false);
    }

    // `flag` is a fixed internal column name (indisreplident|indisprimary), never user input.
    // indkey is an int2vector; its text form is space-separated, so string_to_array + unnest WITH
    // ORDINALITY recovers the column positions in index-key order robustly.
    private static async Task<IReadOnlyList<string>> KeyColumnsForAsync(
        NpgsqlConnection conn, string schema, string table, string flag, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"""
            select a.attname
            from pg_index i
            join pg_class c on c.oid = i.indrelid
            join pg_namespace n on n.oid = c.relnamespace
            cross join lateral unnest(string_to_array(i.indkey::text, ' ')::int[]) with ordinality as k(attnum, ord)
            join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
            where n.nspname = @schema and c.relname = @table and i.{flag}
            order by k.ord
            """,
            conn);
        cmd.Parameters.AddWithValue("schema", schema);
        cmd.Parameters.AddWithValue("table", table);

        var columns = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            columns.Add(reader.GetString(0));
        }

        return columns;
    }

    /// <summary>First-run slot-lifecycle policy on a regular connection. No existing slot is a no-op. An existing
    /// pgoutput slot is dropped, so the re-snapshot recreates it fresh, only when it is this store's own: a slot
    /// this connector created earlier in the run (<paramref name="createdHere"/>: a failed attempt that could not
    /// drop it), or the slot the token <c>--full-refresh</c> discarded was read from
    /// (<see cref="DatasetSpec.DiscardedSyncState"/>) when no other reader has confirmed it past that token. With
    /// no token, a token read from another slot, or that evidence of another reader, the slot may be another
    /// environment's or state store's, and dropping it would silently lose every change that reader has not read
    /// yet, so the run fails, permanent, naming the slot and the ways out. A token stored before tokens named their
    /// slot counts as this slot's, subject to the same evidence check. A slot with a DIFFERENT plugin is a conflict
    /// pz refuses to touch either way.</summary>
    public static async Task ResolveSlotConflictAsync(
        NpgsqlConnection conn, DatasetSpec spec, string slotName, bool createdHere, CancellationToken ct)
    {
        var plugin = (string?)await ScalarAsync(
            conn, "select plugin from pg_replication_slots where slot_name = @name", ct,
            ("name", slotName)).ConfigureAwait(false);

        if (plugin is null)
        {
            return; // fresh -- CreatePgOutputReplicationSlot will make it
        }

        if (!string.Equals(plugin, "pgoutput", StringComparison.Ordinal))
        {
            throw new PzConnectorException(
                $"postgres cdc: slot conflict -- replication slot '{slotName}' already exists with output " +
                $"plugin '{plugin}', not pgoutput; pz will not reuse a foreign slot -- run `pz cdc drop` to " +
                "remove it (or set sync.slot to a name pz owns)",
                isTransient: false);
        }

        var dataset = $"{spec.Source}.{spec.Dataset}";
        if (!createdHere)
        {
            if (spec.DiscardedSyncState is not { } discarded)
            {
                throw new PzConnectorException(
                    $"postgres cdc: replication slot '{slotName}' already exists, and this state store has no " +
                    $"position for '{dataset}'. {NotOwnedAdvice(slotName, dataset)}",
                    isTransient: false);
            }

            var (stored, tokenSlot) = ParseToken(discarded);
            if (tokenSlot is not null && !string.Equals(tokenSlot, slotName, StringComparison.Ordinal))
            {
                throw new PzConnectorException(
                    $"postgres cdc: replication slot '{slotName}' already exists, and this state store's position " +
                    $"for '{dataset}' was read from replication slot '{tokenSlot}', not from it. " +
                    NotOwnedAdvice(slotName, dataset),
                    isTransient: false);
            }

            if (await ConfirmedFlushAsync(conn, slotName, ct).ConfigureAwait(false) is { } flushed && flushed > stored)
            {
                throw new PzConnectorException(ConfirmedPastMessage(slotName, flushed, stored), isTransient: false);
            }
        }

        // This store's own slot: drop it so the snapshot is taken against a fresh consistent point.
        await DropSlotAsync(conn, slotName, ct).ConfigureAwait(false);
    }

    // The ways out of a slot this store does not own, shared by the first-run refusals.
    private static string NotOwnedAdvice(string slotName, string dataset) =>
        "Another environment or state store is probably reading it, and dropping it would lose its changes. Give " +
        $"this one its own slot with `sync.slot`, or, if '{slotName}' is an orphan, drop it " +
        $"(`pz cdc drop --force {dataset}`, or `select pg_drop_replication_slot('{slotName}')`)";

    /// <summary>The refusal when a slot was confirmed past this store's stored position: another reader consumes
    /// it. Its own slot first, then a full refresh: a full refresh on the shared slot would drop that reader's
    /// slot.</summary>
    public static string ConfirmedPastMessage(string slotName, NpgsqlLogSequenceNumber flushed,
        NpgsqlLogSequenceNumber stored) =>
        $"postgres cdc: replication slot '{slotName}' was confirmed past this state store's position " +
        $"({flushed} > {stored}): another reader consumed changes this one has not read, and they cannot be " +
        "replayed. Give this environment its own slot with `sync.slot` first, then run with `--full-refresh` to " +
        "resync (a full refresh on the shared slot would drop the other reader's slot).";

    /// <summary>The refusal when a stored token was read from another slot than the one the dataset now reads
    /// (<c>sync.slot</c> changed): a position in one slot cannot resume another. A '#' in the token's slot is no
    /// slot at all but a newer pz's token format (slot names allow no '#'), so that case says to upgrade.</summary>
    public static string SlotChangedMessage(string slotName, string tokenSlot, string dataset)
    {
        if (tokenSlot.Contains('#', StringComparison.Ordinal))
        {
            return $"postgres cdc: this state store's position for '{dataset}' ('@{tokenSlot}') was written by a " +
                "newer pz, which this one cannot resume. Upgrade pz: once a newer pz has stored a position, an older " +
                "one must not read the dataset.";
        }

        return $"postgres cdc: this state store's position for '{dataset}' was read from replication slot " +
            $"'{tokenSlot}', but the dataset now reads replication slot '{slotName}': a position in one slot cannot " +
            $"resume another. Run with `--full-refresh` to snapshot into '{slotName}'; if nothing else reads " +
            $"'{tokenSlot}', drop it (`select pg_drop_replication_slot('{tokenSlot}')`)";
    }

    /// <summary>For `pz cdc status`/`drop`: why the existing slot is evidently not the stored
    /// <paramref name="token"/>'s own (it was read from another slot, or another reader confirmed the slot past
    /// it), or null when it may be. Never drops or changes anything.</summary>
    public static async Task<string?> OwnershipConflictAsync(
        NpgsqlConnection conn, string slotName, string token, CancellationToken ct)
    {
        var (stored, tokenSlot) = ParseToken(token);
        if (tokenSlot is not null && !string.Equals(tokenSlot, slotName, StringComparison.Ordinal))
        {
            return $"this state store's position was read from replication slot '{tokenSlot}', not from '{slotName}'";
        }

        return await ConfirmedFlushAsync(conn, slotName, ct).ConfigureAwait(false) is { } flushed && flushed > stored
            ? $"replication slot '{slotName}' was confirmed past this state store's position ({flushed} > {stored}), " +
              "so another reader consumes it"
            : null;
    }

    /// <summary>The slot's <c>confirmed_flush_lsn</c>: how far its readers have confirmed. Null when the slot does
    /// not exist (or has never confirmed anything).</summary>
    public static async Task<NpgsqlLogSequenceNumber?> ConfirmedFlushAsync(
        NpgsqlConnection conn, string slotName, CancellationToken ct) =>
        await ScalarAsync(
            conn, "select confirmed_flush_lsn from pg_replication_slots where slot_name = @name", ct,
            ("name", slotName)).ConfigureAwait(false) is NpgsqlLogSequenceNumber lsn
            ? lsn
            : null;

    /// <summary>Drops a slot this run's own snapshot just created, when that snapshot failed or was abandoned,
    /// so that neither a retry nor the next run finds it and refuses. Best-effort, on its own short deadline
    /// (the caller's token may be the one that was cancelled): the read's own failure is the error to report.
    /// Returns whether the slot is gone; when it is not, the caller keeps reporting its token, so the run's
    /// cleanup tries again after advancement, and a retry in the run treats the slot as its own. Over the
    /// replication protocol with WAIT, because the connection that created the slot may still be closing, which
    /// keeps the slot active for a moment and makes <c>pg_drop_replication_slot</c> fail.</summary>
    public static async Task<bool> DropCreatedSlotAsync(string connectionString, string slotName)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        try
        {
            await using var replication = new Npgsql.Replication.LogicalReplicationConnection(connectionString);
            await replication.Open(deadline.Token).ConfigureAwait(false);
            await replication.DropReplicationSlot(slotName, wait: true, deadline.Token).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is NpgsqlException or OperationCanceledException or TimeoutException)
        {
            return false; // best-effort: see the summary
        }
    }

    /// <summary>`pz cdc drop`: drops <paramref name="slotName"/> if it exists; a missing slot
    /// is a no-op (idempotent -- dropping an already-dropped dataset must never error).</summary>
    public static async Task DropSlotIfExistsAsync(NpgsqlConnection conn, string slotName, CancellationToken ct)
    {
        var exists = await ScalarAsync(
            conn, "select 1 from pg_replication_slots where slot_name = @name", ct, ("name", slotName))
            .ConfigureAwait(false) is not null;
        if (exists)
        {
            await DropSlotAsync(conn, slotName, ct).ConfigureAwait(false);
        }
    }

    private static async Task DropSlotAsync(NpgsqlConnection conn, string slotName, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand("select pg_drop_replication_slot(@name)", conn);
        drop.Parameters.AddWithValue("name", slotName);
        await drop.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async Task<object?> ScalarAsync(
        NpgsqlConnection conn, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var (name, value) in parameters)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        var result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is DBNull ? null : result;
    }

    // array_agg over an empty/absent table yields a single null row rather than an empty array -- treat
    // that the same as "no columns" instead of a null-reference on the caller's .All().
    private static async Task<string[]> ScalarArrayAsync(
        NpgsqlConnection conn, string sql, CancellationToken ct, params (string Name, object Value)[] parameters) =>
        await ScalarAsync(conn, sql, ct, parameters).ConfigureAwait(false) as string[] ?? [];
}

/// <summary>The replication slots one connector instance's cdc snapshots created, by server and name. The
/// connector lives for the run, so a snapshot attempt that finds a slot listed here knows an earlier attempt of
/// the same run created it (and could not drop it after failing): it is the run's own, not another store's.</summary>
internal sealed class CreatedSlots
{
    private readonly ConcurrentDictionary<string, byte> _slots = new(StringComparer.Ordinal);

    public void Add(string connectionString, string slotName) => _slots[Key(connectionString, slotName)] = 0;

    public void Remove(string connectionString, string slotName) => _slots.TryRemove(Key(connectionString, slotName), out _);

    public bool Contains(string connectionString, string slotName) => _slots.ContainsKey(Key(connectionString, slotName));

    private static string Key(string connectionString, string slotName) => connectionString + "\n" + slotName;
}
