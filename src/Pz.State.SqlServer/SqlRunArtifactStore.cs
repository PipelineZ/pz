using System.Data;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.State.SqlServer;

/// <summary>The SQL Server implementation of
/// <see cref="IRunArtifactStore"/>, backed by <c>{schema}.runs</c>/<c>run_nodes</c>/<c>run_events</c>
/// (see <see cref="SqlStateSchema"/>).
///
/// <see cref="WriteSnapshot"/> narrows the local backend's "rewrite the whole document" to "upsert the
/// run header plus every node in <paramref name="completed"/>" -- the per-node cadence
/// (called after EVERY node completion) is what makes this affordable over a network. First-class
/// columns hold exactly what `pz retry`/`pz state show` filter on (status, kind, rows_moved,
/// duration_ms, error_code/message, provenance, the watermark triple); the additive-optional ABI
/// payloads (<see cref="NodeResult.Timings"/>, <see cref="NodeResult.Ops"/>,
/// <see cref="NodeResult.Partitions"/>, <see cref="NodeResult.Delivery"/>, <see cref="NodeResult.Cdc"/>,
/// <see cref="NodeResult.Observed"/>) go together into one JSON <c>payload</c> column, so a future
/// additive ABI field costs no migration.
///
/// **Collation decision (deliberate, not a default):** unlike <c>state.scope</c>/<c>state_key</c>
/// (arbitrary user-controlled text, where SQL Server's default case-insensitive collation silently
/// folded "A" and "a" together), <c>run_id</c> and <c>node_id</c> stay on the schema's default
/// collation. Both value domains are fixed-shape and case-unambiguous: a run id is
/// <c>yyyyMMddTHHmmssfff'Z-'xxxx</c> (<see cref="Pz.Cli"/>'s <c>RunCommand.ExecuteRun</c>) -- digits and
/// two always-uppercase literals ('T', 'Z') at fixed positions, plus a lowercase-only hex suffix; a node
/// id is <see cref="Pz.Core.Dag.NodeId.Compute"/>'s lowercase hex digest. Neither domain contains a
/// character with a differently-cased counterpart that could also appear in the same domain, so no two
/// distinct legitimate values can compare equal, and ordering matches
/// <see cref="StringComparer.Ordinal"/> exactly (digits and fixed literals sort identically under every
/// SQL Server collation; the differentiating character between any two distinct ids is always a digit or
/// a lowercase hex digit, never a case-foldable letter pair). A collation change here would be
/// unrequested complexity fixing a defect that cannot occur for these two domains.</summary>
public sealed class SqlRunArtifactStore(SqlStateConnection connection, string projectName, TimeProvider? time = null)
    : IRunArtifactStore
{
    /// <summary>Matches this file's <c>sp_executesql</c>-declared lengths for the string values that
    /// come from user-authored project content rather than pz's own fixed-shape identifiers -- see
    /// <see cref="CheckLength"/>. <c>run_id</c>/<c>node_id</c> are excluded (this class's own doc
    /// comment above explains why their fixed shape makes a length guard unnecessary); <c>status</c>,
    /// <c>kind</c>, <c>error_code</c> and <c>provenance</c> are pz's own fixed vocabulary, never
    /// user-authored text.</summary>
    private const int MaxProjectNameLength = 256;

    private const int MaxNodeNameLength = 512;

    private const int MaxWatermarkCursorLength = 256;

    private const int MaxWatermarkTypeLength = 64;

    private const int MaxWatermarkValueLength = 256;

    /// <summary>Serializes concurrent <see cref="WriteSnapshot"/> calls for the SAME run id within this
    /// store instance -- mirrors <c>LocalRunArtifactStore</c>'s per-run <c>RunResultsWriter</c> lock
    /// (that class's doc comment): two <c>NodeCompleted</c> callbacks racing on the same run must never
    /// interleave their upserts of the <c>runs</c> header row.</summary>
    private readonly Dictionary<string, Lock> _runLocks = new(StringComparer.Ordinal);

    private readonly Lock _runLocksGate = new();

    /// <summary>The per-node fingerprint (see <see cref="NodeFingerprint"/>) this store last
    /// successfully upserted, keyed by run id then node id -- what turns <c>SnapshotRunEvents</c>'s
    /// cumulative node list (every node completed so far, re-sent whole on every call) back into a
    /// delta. Without it a 300-node run would cost ~45k round trips (1+2+...+300 upserts across 300
    /// snapshots); with it a node's row is upserted once when new, then again only if its content
    /// genuinely changes.
    /// Guarded by <see cref="LockFor"/> the same as the rest of a run's state -- every read/write of an
    /// entry happens inside that run's <c>lock</c> block in <see cref="WriteSnapshot"/>.</summary>
    private readonly Dictionary<string, Dictionary<string, string>> _lastWritten = new(StringComparer.Ordinal);

    private readonly Lock _lastWrittenGate = new();

    private long _nodeUpsertCount;

    /// <summary>Total number of <see cref="UpsertNode"/> calls this store instance has actually executed
    /// -- i.e. excluding nodes skipped because their fingerprint was already current. Internal test-only
    /// seam (mirrors <see cref="SqlEventSink"/>'s <c>ForTests</c> members): proves the delta behavior by
    /// counting round trips across a sequence of growing snapshots, rather than trusting timing.</summary>
    internal long NodeUpsertCountForTests => Interlocked.Read(ref _nodeUpsertCount);

    /// <summary>Retried by <see cref="SqlStateConnection.Execute{T}"/> on a transient failure -- safe
    /// because a failure before <c>Commit()</c> rolls the whole transaction back (nothing applied), and a
    /// failure after commit but before the acknowledgment reaches this caller just means the retry
    /// upserts the same rows again: every statement here is `UPDATE ... IF @@ROWCOUNT = 0 INSERT`, so
    /// replaying it produces the same end state, never a duplicate.</summary>
    public void WriteSnapshot(string runId, string startedAtIso, IReadOnlyList<NodeResult> completed, string status,
        long? eventsDropped = null, RunPhasesPayload? phases = null, IReadOnlyList<LoadedExtension>? extensions = null,
        string? command = null)
    {
        // phases, extensions: not stored -- the SQL backend keeps node results and the run header only. The
        // command is a header column (schema version 4): "run" unless a `pz test` says otherwise.
        // Checked up front, before any connection/transaction opens: SQL Server assigns an over-long
        // input value into the matching sp_executesql declared length silently (no truncation warning,
        // no error), so a value past that length would be stored -- and later read back -- truncated
        // instead of failing loudly.
        CheckLength("project name", projectName, MaxProjectNameLength, authored: true);
        foreach (var node in completed)
        {
            CheckLength("node name", node.Name, MaxNodeNameLength, authored: true);
            if (node.WatermarkCandidate is { } candidate)
            {
                CheckLength("watermark cursor", candidate.Cursor, MaxWatermarkCursorLength, authored: true);
                CheckLength("watermark type", candidate.TypeName, MaxWatermarkTypeLength, authored: false);
                if (!node.WatermarkWithheld)
                {
                    CheckLength("watermark value", candidate.Value, MaxWatermarkValueLength, authored: false);
                }
            }
        }

        lock (LockFor(runId))
        {
            connection.Execute<object?>(sqlConnection =>
            {
                var lastWritten = LastWrittenFor(runId);
                // Collected up front, committed to `lastWritten` only after the transaction actually
                // commits (below) -- a rolled-back or otherwise failed write must leave every node's
                // tracked fingerprint exactly as it was, so the NEXT snapshot retries it rather than
                // wrongly believing it is already durable.
                var newlyWritten = new List<(string NodeId, string Fingerprint)>();

                using var transaction = sqlConnection.BeginTransaction();
                try
                {
                    UpsertRunHeader(sqlConnection, transaction, runId, startedAtIso, status, eventsDropped,
                        command ?? "run");
                    foreach (var node in completed)
                    {
                        var fingerprint = NodeFingerprint(node);
                        if (lastWritten.TryGetValue(node.Id.Value, out var priorFingerprint) &&
                            priorFingerprint == fingerprint)
                        {
                            continue;
                        }

                        UpsertNode(sqlConnection, transaction, runId, node);
                        Interlocked.Increment(ref _nodeUpsertCount);
                        newlyWritten.Add((node.Id.Value, fingerprint));
                    }

                    transaction.Commit();
                }
                catch
                {
                    transaction.Rollback();
                    throw;
                }

                foreach (var (nodeId, fingerprint) in newlyWritten)
                {
                    lastWritten[nodeId] = fingerprint;
                }

                return null;
            });
        }
    }

    public PriorRun? ReadLatest() => ReadAllNewestFirst().FirstOrDefault();

    /// <summary>Lazily enumerated (RunResultsReader.cs's class doc, mirrored here): the id list is one
    /// cheap index-only scan of <c>runs</c>, but each run's header + nodes are only read as enumeration
    /// reaches them -- so <see cref="ReadLatest"/> (<c>FirstOrDefault</c>) costs one run's worth of
    /// reading in the common case, never every stored run.
    ///
    /// Not retried: one connection is held open across the whole lazy enumeration (every <see
    /// cref="ReadRun"/> call below reuses it), and a transient mid-enumeration failure would need a new
    /// connection to recover from -- out of scope for a `pz retry`/`pz state show` read path that a
    /// caller can simply invoke again.</summary>
    public IEnumerable<PriorRun> ReadAllNewestFirst()
    {
        using var sqlConnection = connection.Open();
        List<string> runIds;
        bool hasCommand;
        try
        {
            using var command = new SqlCommand(
                "DECLARE @sql NVARCHAR(MAX) = N'SELECT run_id FROM ' + QUOTENAME(@schema) + " +
                "N'.runs ORDER BY run_id DESC'; " +
                "EXEC sp_executesql @sql;",
                sqlConnection);
            command.Parameters.AddWithValue("@schema", connection.Schema);

            runIds = [];
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    runIds.Add(reader.GetString(0));
                }
            }

            // A reader that does not migrate (`pz runs`, `pz test`) may meet a store from before schema version 4,
            // which has no command column: its runs then read as "command unknown".
            using var probe = new SqlCommand(
                "SELECT CASE WHEN COL_LENGTH(QUOTENAME(@schema) + N'.runs', N'command') IS NULL THEN 0 ELSE 1 END",
                sqlConnection);
            probe.Parameters.AddWithValue("@schema", connection.Schema);
            hasCommand = Convert.ToInt32(probe.ExecuteScalar(), CultureInfo.InvariantCulture) == 1;
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            throw connection.QueryFailed(ex);
        }

        foreach (var runId in runIds)
        {
            PriorRun run;
            try
            {
                run = ReadRun(sqlConnection, runId, hasCommand);
            }
            catch (UnreadableRunException)
            {
                // Skip-the-unreadable (RunResultsReader.cs's class doc): a run whose stored data cannot
                // be parsed falls through to the next older one rather than failing `pz retry` outright.
                continue;
            }

            yield return run;
        }
    }

    public IReadOnlyList<RunCandidate> ListCandidates() =>
        connection.Execute(sqlConnection =>
        {
            using var command = new SqlCommand(
                "DECLARE @sql NVARCHAR(MAX) = N'SELECT run_id FROM ' + QUOTENAME(@schema) + N'.runs'; " +
                "EXEC sp_executesql @sql;",
                sqlConnection);
            command.Parameters.AddWithValue("@schema", connection.Schema);

            var candidates = new List<RunCandidate>();
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                // A remote candidate never carries staging (DeleteStaging is local-only because
                // staging never leaves the machine) or a live-run lock (that concept is
                // filesystem-only, RunDirLock) -- both always false/zero here.
                candidates.Add(new RunCandidate(reader.GetString(0), HasStaging: false, StagingBytes: 0, TotalBytes: 0, IsLive: false));
            }

            return (IReadOnlyList<RunCandidate>)candidates;
        });

    /// <summary>Idempotent: deleting an absent run is a no-op (each DELETE simply affects zero rows),
    /// never an error. Spans all three tables in one transaction -- the schema declares no foreign
    /// keys, so nothing cascades on its own. Safe to retry on a transient failure for the same reason:
    /// a failure before commit rolls back, and DELETE is naturally idempotent if the commit itself
    /// actually landed before a lost acknowledgment.</summary>
    public void Delete(string runId)
    {
        connection.Execute<object?>(sqlConnection =>
        {
            using var transaction = sqlConnection.BeginTransaction();
            try
            {
                DeleteFrom(sqlConnection, transaction, "run_events", runId);
                DeleteFrom(sqlConnection, transaction, "run_nodes", runId);
                DeleteFrom(sqlConnection, transaction, "runs", runId);
                transaction.Commit();
            }
            catch
            {
                transaction.Rollback();
                throw;
            }

            return null;
        });

        // A deleted run's rows are gone, so a fingerprint recorded against this run id (however
        // unlikely a run id is ever reused) must not survive to wrongly skip a future WriteSnapshot's
        // upsert of the same node content.
        lock (_lastWrittenGate)
        {
            _lastWritten.Remove(runId);
        }
    }

    /// <summary>Gets (creating if absent) the per-node fingerprint map for one run. Only the dictionary
    /// LOOKUP is guarded by <see cref="_lastWrittenGate"/> -- reads/writes of entries inside the returned
    /// map are safe without it because every caller already holds <c>LockFor(runId)</c> for the whole
    /// duration it touches them (<see cref="WriteSnapshot"/>'s one call site).</summary>
    private Dictionary<string, string> LastWrittenFor(string runId)
    {
        lock (_lastWrittenGate)
        {
            if (!_lastWritten.TryGetValue(runId, out var perNode))
            {
                perNode = new Dictionary<string, string>(StringComparer.Ordinal);
                _lastWritten[runId] = perNode;
            }

            return perNode;
        }
    }

    /// <summary>A stable, order-independent fingerprint of exactly the columns <see cref="UpsertNode"/>
    /// writes -- built from the same resolved (string/long) values rather than compared via
    /// <see cref="NodeResult"/>'s own record equality, which would compare <see cref="NodeResult.Observed"/>'s
    /// <c>Columns</c> list by reference, not value, and so could never recognize two calls with
    /// equivalent-but-distinct column lists as unchanged. The unit separator cannot appear in any of
    /// these fields (none of them are free-form except `error_message`/payload JSON, and U+001F is a
    /// non-printable control character no legitimate error message or JSON text contains), so distinct
    /// field tuples can never collide onto the same joined string.</summary>
    private static string NodeFingerprint(NodeResult node)
    {
        var provenance = NodeResultJson.ProvenanceName(node.Provenance) ?? "";
        var payload = SerializePayload(node) ?? "";
        return string.Join('\u001f',
            node.Name, node.Kind.ToString(), NodeResultJson.StatusName(node.Status),
            node.RowsMoved.ToString(CultureInfo.InvariantCulture),
            ((long)node.Duration.TotalMilliseconds).ToString(CultureInfo.InvariantCulture),
            node.Error?.Code ?? "", node.Error?.Message ?? "", provenance,
            node.WatermarkCandidate?.Cursor ?? "", node.WatermarkCandidate?.TypeName ?? "",
            node.WatermarkCandidate?.Value ?? "", payload);
    }

    private Lock LockFor(string runId)
    {
        lock (_runLocksGate)
        {
            if (!_runLocks.TryGetValue(runId, out var runLock))
            {
                runLock = new Lock();
                _runLocks[runId] = runLock;
            }

            return runLock;
        }
    }

    /// <summary><paramref name="eventsDropped"/> folds the run's
    /// persisted-event drop count into this upsert instead of relying on <c>SqlEventSink</c>'s own
    /// dispose-time UPDATE, which silently no-ops when no <c>runs</c> row exists yet for this run id --
    /// an unenforced ordering invariant between two independently-constructed components. Null (every
    /// per-node snapshot, and the terminal snapshot taken before the event sink is disposed) leaves the
    /// column as-is via <c>COALESCE</c>, so only the composition site's one post-dispose call ever
    /// actually changes it; a fresh INSERT with no known count yet defaults to 0.
    /// <c>SqlEventSink.DisposeAsync</c>'s own UPDATE stays in place as a backstop for a run whose
    /// artifacts are local-only (<c>state.artifacts: false</c>) but events are remote, which never calls
    /// this method at all.</summary>
    private void UpsertRunHeader(SqlConnection sqlConnection, SqlTransaction transaction, string runId,
        string startedAtIso, string status, long? eventsDropped, string runCommand)
    {
        var startedAt = ParseIso(startedAtIso);
        var finishedAt = IsTerminal(status)
            ? (time ?? TimeProvider.System).GetUtcNow().UtcDateTime
            : (DateTime?)null;

        using var command = new SqlCommand(
            "DECLARE @sql NVARCHAR(MAX) = N'" +
            "UPDATE ' + QUOTENAME(@schema) + N'.runs SET status = @status, finished_at = @finished_at, " +
            "events_dropped = COALESCE(@events_dropped, events_dropped), command = @command " +
            "WHERE run_id = @run_id; " +
            "IF @@ROWCOUNT = 0 " +
            "INSERT INTO ' + QUOTENAME(@schema) + N'.runs " +
            "(run_id, project, status, started_at, finished_at, events_dropped, command) " +
            "VALUES (@run_id, @project, @status, @started_at, @finished_at, COALESCE(@events_dropped, 0), " +
            "@command);'; " +
            "EXEC sp_executesql @sql, " +
            "N'@run_id NVARCHAR(64), @project NVARCHAR(256), @status NVARCHAR(32), " +
            "@started_at DATETIME2, @finished_at DATETIME2, @events_dropped INT, @command NVARCHAR(16)', " +
            "@run_id = @run_id, @project = @project, @status = @status, " +
            "@started_at = @started_at, @finished_at = @finished_at, @events_dropped = @events_dropped, " +
            "@command = @command;",
            sqlConnection, transaction);
        command.Parameters.AddWithValue("@schema", connection.Schema);
        command.Parameters.AddWithValue("@run_id", runId);
        command.Parameters.AddWithValue("@project", projectName);
        command.Parameters.AddWithValue("@status", status);
        command.Parameters.AddWithValue("@started_at", startedAt);
        command.Parameters.AddWithValue("@finished_at", (object?)finishedAt ?? DBNull.Value);
        command.Parameters.AddWithValue("@events_dropped",
            eventsDropped is { } dropped ? (int)Math.Min(dropped, int.MaxValue) : DBNull.Value);
        command.Parameters.AddWithValue("@command", runCommand);
        command.ExecuteNonQuery();
    }

    private void UpsertNode(SqlConnection sqlConnection, SqlTransaction transaction, string runId, NodeResult node)
    {
        var provenance = NodeResultJson.ProvenanceName(node.Provenance);
        var payload = SerializePayload(node);

        using var command = new SqlCommand(
            "DECLARE @sql NVARCHAR(MAX) = N'" +
            "UPDATE ' + QUOTENAME(@schema) + N'.run_nodes SET name = @name, kind = @kind, status = @status, " +
            "rows_moved = @rows_moved, duration_ms = @duration_ms, error_code = @error_code, " +
            "error_message = @error_message, provenance = @provenance, " +
            "watermark_cursor = @watermark_cursor, watermark_type = @watermark_type, " +
            "watermark_value = @watermark_value, payload = @payload " +
            "WHERE run_id = @run_id AND node_id = @node_id; " +
            "IF @@ROWCOUNT = 0 " +
            "INSERT INTO ' + QUOTENAME(@schema) + N'.run_nodes " +
            "(run_id, node_id, name, kind, status, rows_moved, duration_ms, error_code, error_message, " +
            "provenance, watermark_cursor, watermark_type, watermark_value, payload) " +
            "VALUES (@run_id, @node_id, @name, @kind, @status, @rows_moved, @duration_ms, @error_code, " +
            "@error_message, @provenance, @watermark_cursor, @watermark_type, @watermark_value, @payload);'; " +
            "EXEC sp_executesql @sql, " +
            "N'@run_id NVARCHAR(64), @node_id NVARCHAR(128), @name NVARCHAR(512), @kind NVARCHAR(32), " +
            "@status NVARCHAR(32), @rows_moved BIGINT, @duration_ms BIGINT, @error_code NVARCHAR(16), " +
            "@error_message NVARCHAR(MAX), @provenance NVARCHAR(32), @watermark_cursor NVARCHAR(256), " +
            "@watermark_type NVARCHAR(64), @watermark_value NVARCHAR(256), @payload NVARCHAR(MAX)', " +
            "@run_id = @run_id, @node_id = @node_id, @name = @name, @kind = @kind, @status = @status, " +
            "@rows_moved = @rows_moved, @duration_ms = @duration_ms, @error_code = @error_code, " +
            "@error_message = @error_message, @provenance = @provenance, " +
            "@watermark_cursor = @watermark_cursor, @watermark_type = @watermark_type, " +
            "@watermark_value = @watermark_value, @payload = @payload;",
            sqlConnection, transaction);

        command.Parameters.AddWithValue("@schema", connection.Schema);
        command.Parameters.AddWithValue("@run_id", runId);
        command.Parameters.AddWithValue("@node_id", node.Id.Value);
        command.Parameters.AddWithValue("@name", node.Name);
        command.Parameters.AddWithValue("@kind", node.Kind.ToString());
        command.Parameters.AddWithValue("@status", NodeResultJson.StatusName(node.Status));
        command.Parameters.AddWithValue("@rows_moved", node.RowsMoved);
        command.Parameters.AddWithValue("@duration_ms", (long)node.Duration.TotalMilliseconds);
        command.Parameters.AddWithValue("@error_code", (object?)node.Error?.Code ?? DBNull.Value);
        command.Parameters.Add("@error_message", SqlDbType.NVarChar, -1).Value = (object?)node.Error?.Message ?? DBNull.Value;
        command.Parameters.AddWithValue("@provenance", (object?)provenance ?? DBNull.Value);
        command.Parameters.AddWithValue("@watermark_cursor", (object?)node.WatermarkCandidate?.Cursor ?? DBNull.Value);
        command.Parameters.AddWithValue("@watermark_type", (object?)node.WatermarkCandidate?.TypeName ?? DBNull.Value);
        // A withheld value (its cursor column is marked) is stored as NULL beside a cursor and type: only the run's own
        // staging keeps it.
        command.Parameters.AddWithValue("@watermark_value",
            node.WatermarkWithheld ? DBNull.Value : (object?)node.WatermarkCandidate?.Value ?? DBNull.Value);
        command.Parameters.Add("@payload", SqlDbType.NVarChar, -1).Value = (object?)payload ?? DBNull.Value;
        command.ExecuteNonQuery();
    }

    /// <summary>Reads one run's header + nodes. Throws <see cref="UnreadableRunException"/> (caught by
    /// <see cref="ReadAllNewestFirst"/>) when the stored data cannot be parsed -- currently only an
    /// unparseable <c>payload</c> column (SQL Server enforces every other column's type, so there is
    /// nothing else here that CAN be malformed short of that).</summary>
    private PriorRun ReadRun(SqlConnection sqlConnection, string runId, bool hasCommand)
    {
        try
        {
            string status;
            string startedAtIso;
            string? finishedAtIso;
            string? runCommand;
            using (var command = new SqlCommand(
                "DECLARE @sql NVARCHAR(MAX) = N'SELECT status, started_at, finished_at, " +
                (hasCommand ? "command" : "CAST(NULL AS NVARCHAR(16))") + " FROM ' + " +
                "QUOTENAME(@schema) + N'.runs WHERE run_id = @run_id'; " +
                "EXEC sp_executesql @sql, N'@run_id NVARCHAR(64)', @run_id = @run_id;",
                sqlConnection))
            {
                command.Parameters.AddWithValue("@schema", connection.Schema);
                command.Parameters.AddWithValue("@run_id", runId);
                using var reader = command.ExecuteReader();
                if (!reader.Read())
                {
                    // The header vanished between the id scan and this read (e.g. a concurrent
                    // Delete) -- treated the same as any other unreadable run rather than throwing.
                    throw new UnreadableRunException();
                }

                status = reader.GetString(0);
                startedAtIso = ArtifactTimestamp.Render(reader.GetDateTime(1));
                finishedAtIso = reader.IsDBNull(2) ? null : ArtifactTimestamp.Render(reader.GetDateTime(2));
                runCommand = reader.IsDBNull(3) ? null : reader.GetString(3);
            }

            var nodes = new List<PriorNode>();
            using (var command = new SqlCommand(
                "DECLARE @sql NVARCHAR(MAX) = N'SELECT node_id, name, status, kind, rows_moved, " +
                "watermark_cursor, watermark_type, watermark_value, payload, provenance, error_code, error_message FROM ' + " +
                "QUOTENAME(@schema) + N'.run_nodes WHERE run_id = @run_id'; " +
                "EXEC sp_executesql @sql, N'@run_id NVARCHAR(64)', @run_id = @run_id;",
                sqlConnection))
            {
                command.Parameters.AddWithValue("@schema", connection.Schema);
                command.Parameters.AddWithValue("@run_id", runId);
                using var reader = command.ExecuteReader();
                while (reader.Read())
                {
                    var payload = reader.IsDBNull(8) ? null : reader.GetString(8);
                    ValidatePayload(payload);

                    var cursor = reader.IsDBNull(5) ? null : reader.GetString(5);
                    var type = reader.IsDBNull(6) ? null : reader.GetString(6);
                    var value = reader.IsDBNull(7) ? null : reader.GetString(7);
                    var provenance = reader.IsDBNull(9) ? null : reader.GetString(9);

                    nodes.Add(new PriorNode(
                        reader.GetString(0),
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetInt64(4),
                        // A cursor and type with no value: the run withheld the value of a marked cursor column.
                        cursor is null || type is null ? null
                            : value is null ? new PriorWatermark(cursor, type, "") { Withheld = true }
                            : new PriorWatermark(cursor, type, value),
                        ParseObservedSchema(payload),
                        Error: ParseError(payload, reader.IsDBNull(10) ? null : reader.GetString(10),
                            reader.IsDBNull(11) ? null : reader.GetString(11)),
                        Provenance: provenance,
                        Profile: ParseProfile(payload))
                    {
                        DataAsOf = ParseDataAsOf(payload),
                        CheckObserved = ParseObserved(payload),
                    });
                }
            }

            // NULL: written before the store recorded the command (schema version 4), so unknown, never guessed.
            return new PriorRun(runId, status, nodes, startedAtIso, finishedAtIso, runCommand)
            {
                CommandUnknown = runCommand is null,
            };
        }
        catch (UnreadableRunException)
        {
            throw;
        }
        catch (Exception ex) when (ex is SqlException or InvalidOperationException)
        {
            throw connection.QueryFailed(ex);
        }
    }

    private void DeleteFrom(SqlConnection sqlConnection, SqlTransaction transaction, string table, string runId)
    {
        using var command = new SqlCommand(
            "DECLARE @sql NVARCHAR(MAX) = N'DELETE FROM ' + QUOTENAME(@schema) + N'.' + QUOTENAME(@table) + " +
            "N' WHERE run_id = @run_id'; " +
            "EXEC sp_executesql @sql, N'@run_id NVARCHAR(64)', @run_id = @run_id;",
            sqlConnection, transaction);
        command.Parameters.AddWithValue("@schema", connection.Schema);
        command.Parameters.AddWithValue("@table", table);
        command.Parameters.AddWithValue("@run_id", runId);
        command.ExecuteNonQuery();
    }

    /// <summary>Marker for "this row's stored data cannot be parsed" (currently: a corrupt
    /// <c>payload</c> column) -- distinct from <see cref="SqlException"/>/<see cref="InvalidOperationException"/>
    /// so a genuine connectivity failure is never mistaken for skip-the-unreadable.</summary>
    private sealed class UnreadableRunException : Exception;

    /// <summary>Parses the <c>observed_schema</c> object out of a node's <c>payload</c> column through the
    /// same reader the local store uses (<see cref="NodeResultJson.ReadObservedSchema"/>) --
    /// <see cref="PriorNode.Observed"/> must be populated for a SQL-backed run too, or <c>pz schema accept</c> is a no-op under
    /// <c>state: {backend: sqlserver}</c>.
    /// Omit-when-absent: null payload, no <c>observed_schema</c> property, or a shape missing
    /// <c>hintsHash</c>/<c>columns</c> all yield null rather than throwing -- <see cref="ValidatePayload"/>
    /// is what already guards against a payload column that isn't valid JSON at all. Internal (mirroring
    /// <see cref="SqlEventSink"/>'s <c>ForTests</c> seam via this assembly's <c>InternalsVisibleTo</c>) so
    /// the SerializePayload/ParseObservedSchema round-trip can be proven without Docker.</summary>
    internal static ObservedSchema? ParseObservedSchema(string? payload)
    {
        if (payload is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(payload);
        if (!document.RootElement.TryGetProperty("observed_schema", out var obsElement) ||
            obsElement.ValueKind != JsonValueKind.Object)
        {
            return null;
        }

        return NodeResultJson.ReadObservedSchema(obsElement);
    }

    /// <summary>The node's data profile from the payload, null when it opted out (no <c>profile</c> property) or the
    /// payload is absent -- what <c>pz profile</c> reads under <c>state: {backend: sqlserver}</c>.</summary>
    internal static Pz.Contracts.NodeProfile? ParseProfile(string? payload)
    {
        if (payload is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(payload);
        return document.RootElement.TryGetProperty("profile", out var element) && element.ValueKind == JsonValueKind.Object
            ? Pz.Contracts.NodeProfileJson.Read(element)
            : null;
    }

    /// <summary>The sink's <c>dataAsOf</c> from the payload, null when absent: a carried-forward sink keeps it.</summary>
    internal static Pz.Contracts.DataAsOf? ParseDataAsOf(string? payload)
    {
        if (payload is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(payload);
        return document.RootElement.TryGetProperty("dataAsOf", out var element)
            ? Pz.Contracts.DataFactsJson.ReadDataAsOf(element)
            : null;
    }

    /// <summary>The check's <c>observed</c> from the payload, null when absent.</summary>
    internal static Pz.Contracts.CheckObserved? ParseObserved(string? payload)
    {
        if (payload is null)
        {
            return null;
        }

        using var document = JsonDocument.Parse(payload);
        return document.RootElement.TryGetProperty("observed", out var element)
            ? Pz.Contracts.DataFactsJson.ReadObserved(element)
            : null;
    }

    /// <summary>The failed node's error: the code and message from their columns, the class and fingerprint
    /// from the payload. Null when the node has no error code (a success stores an empty one).</summary>
    internal static PriorError? ParseError(string? payload, string? code, string? message)
    {
        if (string.IsNullOrEmpty(code))
        {
            return null;
        }

        string? errorClass = null;
        string? fingerprint = null;
        if (payload is not null)
        {
            using var document = JsonDocument.Parse(payload);
            if (document.RootElement.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.Object)
            {
                errorClass = error.TryGetProperty("class", out var c) ? c.GetString() : null;
                fingerprint = error.TryGetProperty("fingerprint", out var f) ? f.GetString() : null;
            }
        }

        return new PriorError(code, message ?? "", errorClass, fingerprint);
    }

    private static void ValidatePayload(string? payload)
    {
        if (payload is null)
        {
            return;
        }

        try
        {
            using var document = JsonDocument.Parse(payload);
        }
        catch (JsonException)
        {
            throw new UnreadableRunException();
        }
    }

    /// <summary>The additive-optional ABI payloads, serialized together -- same
    /// field shapes/names as <c>RunResultsWriter.WriteNode</c>'s JSON (<see cref="NodeResultJson"/>). Null when every one of them is null, so a node untouched by any of those
    /// features writes no payload at all. Internal for the same no-Docker test seam as
    /// <see cref="ParseObservedSchema"/>.</summary>
    internal static string? SerializePayload(NodeResult node)
    {
        if (node.Timings is null && node.Ops is null && node.Partitions is null &&
            node.Delivery is null && node.Cdc is null && node.Observed is null && node.Facts is null &&
            node.ErrorClass is null && node.Profile is null && node.CheckObserved is null && node.DataAsOf is null)
        {
            return null;
        }

        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream))
        {
            writer.WriteStartObject();

            NodeResultJson.WriteStatsBlocks(writer, node);
            NodeFactsJson.Write(writer, node.Facts);
            if (node.Profile is { } profile)
            {
                Pz.Contracts.NodeProfileJson.Write(writer, profile);
            }

            if (node.CheckObserved is { } checkObserved)
            {
                Pz.Contracts.DataFactsJson.WriteObserved(writer, checkObserved);
            }

            if (node.DataAsOf is { } dataAsOf)
            {
                Pz.Contracts.DataFactsJson.WriteDataAsOf(writer, dataAsOf);
            }

            // The failure class and fingerprint ride in the payload, so no column is added; the error's
            // code and message already have their own columns.
            if (node.ErrorClass is { } errorClass)
            {
                writer.WriteStartObject("error");
                writer.WriteString("class", errorClass);
                if (node.ErrorFingerprint is { } fingerprint)
                {
                    writer.WriteString("fingerprint", fingerprint);
                }

                // The structured failure, the same object run_results.json carries at nodes[].error.diagnostic.
                if (NodeDiagnostics.ToContract(node) is { } diagnostic)
                {
                    Pz.Contracts.DiagnosticsJson.WriteError(writer, "diagnostic", diagnostic);
                }

                writer.WriteEndObject();
            }

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>SQL Server assigns an over-long input value into the matching <c>sp_executesql</c>
    /// declared length silently -- no truncation warning, no error -- so a value past that length would
    /// be stored (and later read back) truncated instead of failing loudly. Checked client-side, before
    /// the value ever reaches a command. Never echoes <paramref name="value"/> itself into the message
    /// (it may be a cursor/watermark value carrying data), only its length.</summary>
    private static void CheckLength(string kind, string value, int max, bool authored)
    {
        if (value.Length > max)
        {
            // A value the source produced (a watermark's type or value) is nothing the author can
            // shorten; keeping run artifacts on the local store is the way out, and watermarks and
            // events can stay on SQL Server meanwhile.
            const string keepLocal = "set `state.artifacts: false` in project.yml to keep run artifacts " +
                "(the resume/retry record) on the local store";
            throw new PzConfigException(new PzError(PzErrorCode.SqlStateValueTooLong,
                $"{kind} is {value.Length} characters, which exceeds the {max}-character limit the SQL " +
                "Server state backend allows for this field, so this run's resume/retry record was not stored.",
                "project.yml", null,
                authored ? $"rename the {kind} to at most {max} characters, or {keepLocal}" : keepLocal));
        }
    }

    private static DateTime ParseIso(string iso) =>
        DateTimeOffset.Parse(iso, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal).UtcDateTime;

    /// <summary>Mirrors <c>RunResultsWriter.WriteSnapshot</c>'s contract: every status but "running" is
    /// terminal (RunResultsReader.cs's <see cref="PriorRun"/> doc lists "running" as the one
    /// non-terminal value a crashed run's last snapshot can be left holding).</summary>
    private static bool IsTerminal(string status) => status != "running";
}
