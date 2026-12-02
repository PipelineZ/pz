using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Npgsql;
using Pz.Cli;
using Pz.TestSupport;
using Testcontainers.PostgreSql;

namespace Pz.EndToEnd.Tests;

/// <summary>The flagship cdc end-to-end proof -- a real `postgres orders
/// (sync: mode: cdc) -&gt; transform -&gt; postgres sink (merge, keys=[id], on_delete: delete)` project run
/// through the real CLI entry point (<see cref="CliApp"/>) against a <c>wal_level=logical</c>
/// Testcontainers postgres. Exercises the whole cdc path end to end: the first-run snapshot, the bounded
/// pgoutput poll (insert/update/delete), delete propagation through the merge sink, an idempotent
/// no-change poll, a --full-refresh re-snapshot, and (test 2) a commit-gated failure replay where a failing
/// sink leaves the sync token unadvanced so the next run replays the same window and converges.
///
/// Joins the "console-redirection" collection like every other class here (pz run writes to the
/// process-global Console). Distinct table names per fact keep the two facts independent in the shared
/// container.</summary>
[Collection("console-redirection")]
public sealed class CdcEndToEndTests : IClassFixture<CdcEndToEndTests.CdcPostgresFixture>, IDisposable
{
    private const string SourceName = "pgsrc";
    private const string SinkName = "pgsink";
    private const string Publication = $"pz_{SourceName}"; // connector default: pz_{source}

    private readonly CdcPostgresFixture _fx;
    /// <summary>The connection block for the read side, kept so WriteSink can rewrite the whole
    /// file: both directions share connections.yml, and a second WriteSink call
    /// (the limited-credentials scenarios) would otherwise duplicate a YAML key.</summary>
    private string _sourceBlock = string.Empty;

    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-e2e-cdc-tests", Guid.NewGuid().ToString("N"));

    /// <summary>Second state stores (<see cref="CopyProject"/>), deleted with <see cref="_work"/>.</summary>
    private readonly List<string> _extraDirs = [];

    public CdcEndToEndTests(CdcPostgresFixture fixture)
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipUnlessImage("postgres:16-alpine");
        _fx = fixture;
    }

    public void Dispose()
    {
        foreach (var dir in _extraDirs.Append(_work))
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    [SkippableFact]
    public async Task Snapshot_then_poll_propagates_inserts_updates_and_deletes()
    {
        const string sourceTable = "cdc_orders_scn1";
        const string sinkTable = "cdc_orders_synced_scn1";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User /* superuser sink */, _fx.Password);

        var seen = new HashSet<string>();

        // Run 1: first-run snapshot -> target mirrors the seeded source.
        var (exit1, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit1);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);

        // Mutate: insert a new key, update an existing key's column, delete a key.
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'four')");
        await ExecuteAsync(admin, $"update public.{sourceTable} set name = 'one-updated' where id = 1");
        await ExecuteAsync(admin, $"delete from public.{sourceTable} where id = 2");

        // Run 2: bounded poll -> target mirrors source again, delete propagated.
        var (exit2, results2) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit2);
        Assert.Equal("success", ByKind(results2)["SourceLoad"].GetProperty("status").GetString());
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
        Assert.Equal(3, await CountAsync(admin, sinkTable)); // 1(updated),3,4 -- 2 was deleted

        // Run 3: no new changes -> succeeds and stays converged (at-least-once boundary replay is a no-op
        // through the idempotent merge + delete-apply).
        var (exit3, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit3);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);

        // Drop the target, then --full-refresh -> fresh snapshot rebuilds it from the current source.
        await ExecuteAsync(admin, $"drop table if exists public.{sinkTable}");
        var (exit4, _) = RunOnce(seen, fullRefresh: true);
        Assert.Equal(ExitCodes.Ok, exit4);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
    }

    [SkippableFact]
    public async Task Sink_failure_leaves_token_unadvanced_and_next_run_replays_and_converges()
    {
        const string sourceTable = "cdc_orders_scn2";
        const string sinkTable = "cdc_orders_synced_scn2";
        const string limitedRole = "cdc_scn2_role";
        const string limitedPassword = "cdc_scn2_pw";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        await ExecuteAsync(admin, $"drop role if exists {limitedRole}");
        WriteProject(sourceTable, sinkTable, _fx.User /* superuser sink for run 1 */, _fx.Password);

        var seen = new HashSet<string>();
        var (exit1, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit1);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);

        var statePath = Path.Combine(_work, ".pz", "state", "sync-state.json");
        var beforeBytes = await File.ReadAllBytesAsync(statePath);

        // Mutate, then point the sink at a role that can create the temp table (SELECT) but cannot apply
        // the merge/deletes (no INSERT/UPDATE/DELETE) -- the sink commit fails AFTER SourceLoad succeeded.
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'four')");
        await ExecuteAsync(admin, $"delete from public.{sourceTable} where id = 2");
        await ExecuteAsync(admin, $"create role {limitedRole} login password '{limitedPassword}'");
        await ExecuteAsync(admin, $"grant connect on database \"{_fx.Database}\" to {limitedRole}");
        await ExecuteAsync(admin, $"grant usage on schema public to {limitedRole}");
        await ExecuteAsync(admin, $"grant select on public.{sinkTable} to {limitedRole}");
        WriteSink(sinkTable, limitedRole, limitedPassword);

        var (exit2, results2) = RunOnce(seen);
        Assert.Equal(ExitCodes.NodeFailures, exit2);
        var byKind2 = ByKind(results2);
        Assert.Equal("success", byKind2["SourceLoad"].GetProperty("status").GetString());
        Assert.Equal("failed", byKind2["SinkWrite"].GetProperty("status").GetString());

        // Commit-gated: the sync token never advanced -- the state file is byte-for-byte unchanged.
        var afterFailureBytes = await File.ReadAllBytesAsync(statePath);
        Assert.Equal(beforeBytes, afterFailureBytes);

        // Heal the role and re-run: the same window replays (token unadvanced) and the target converges --
        // the delete of the already-absent key is a no-op, the merge idempotent.
        await ExecuteAsync(admin, $"grant insert, update, delete on public.{sinkTable} to {limitedRole}");
        var (exit3, results3) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit3);
        Assert.Equal("success", ByKind(results3)["SinkWrite"].GetProperty("status").GetString());
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
        Assert.Equal(3, await CountAsync(admin, sinkTable)); // 1,3,4 -- 2 deleted
    }

    /// <summary>A second state store (a fresh environment) runs `pz test` against the owner's server: the test
    /// reads the table as a plain snapshot and touches no replication slot, so the owner's slot, its position and
    /// the owner's token are exactly as they were, and the owner's next poll gets the change made before the
    /// test.</summary>
    [SkippableFact]
    public async Task Test_from_a_second_state_store_leaves_the_owners_slot_and_position_untouched()
    {
        const string sourceTable = "cdc_orders_scn_test";
        const string sinkTable = "cdc_orders_synced_scn_test";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password, withCheck: true);

        var seen = new HashSet<string>();
        var (exit1, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit1);

        var slotBefore = await SlotAsync(admin, sourceTable);
        Assert.NotNull(slotBefore);
        var slotCountBefore = await SlotCountAsync(admin);
        var ownerState = Path.Combine(_work, ".pz", "state", "sync-state.json");
        var ownerTokenBefore = await File.ReadAllBytesAsync(ownerState);

        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'before-test')");

        var dev = CopyProject("dev");
        var (testExit, testResults) = RunOnce([], projectDir: dev, verb: "test");
        Assert.Equal(ExitCodes.Ok, testExit);
        Assert.Equal("test", testResults.RootElement.GetProperty("command").GetString());
        var source = ByKind(testResults)["SourceLoad"];
        Assert.Equal("success", source.GetProperty("status").GetString());
        Assert.Equal(4, source.GetProperty("rows").GetInt64()); // a full plain snapshot of the table

        Assert.Equal(slotBefore, await SlotAsync(admin, sourceTable));
        Assert.Equal(slotCountBefore, await SlotCountAsync(admin));
        Assert.Equal(ownerTokenBefore, await File.ReadAllBytesAsync(ownerState));
        Assert.False(File.Exists(Path.Combine(dev, ".pz", "state", "sync-state.json")));

        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (5, 'after-test')");
        var (exit2, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit2);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
        Assert.Equal(5, await CountAsync(admin, sinkTable));
    }

    /// <summary>A second state store's first `pz run` finds the owner's slot and refuses, naming the slot and
    /// both ways out; the slot is untouched and the owner's next poll gets every change.</summary>
    [SkippableFact]
    public async Task First_run_from_a_second_state_store_refuses_the_owners_slot()
    {
        const string sourceTable = "cdc_orders_scn_guard";
        const string sinkTable = "cdc_orders_synced_scn_guard";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        var slotBefore = await SlotAsync(admin, sourceTable);
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'before-dev')");

        var dev = CopyProject("dev");
        var (devExit, devResults) = RunOnce([], projectDir: dev);
        Assert.Equal(ExitCodes.NodeFailures, devExit);
        var source = ByKind(devResults)["SourceLoad"];
        Assert.Equal("failed", source.GetProperty("status").GetString());
        var message = source.GetProperty("error").GetProperty("message").GetString()!;
        Assert.Contains($"replication slot 'pz_{SourceName}_{sourceTable}' already exists", message);
        Assert.Contains($"no position for '{SourceName}.{sourceTable}'", message);
        Assert.Contains("sync.slot", message);
        Assert.Contains("pz cdc drop --force", message);
        Assert.Equal(slotBefore, await SlotAsync(admin, sourceTable));
        Assert.False(File.Exists(Path.Combine(dev, ".pz", "state", "sync-state.json")));

        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (5, 'after-dev')");
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
        Assert.Equal(5, await CountAsync(admin, sinkTable));
    }

    /// <summary>Two stores read one slot, each with its own token (the shape a shared slot reaches): the other
    /// store's polls confirm the slot past the owner's token, so the owner's next poll fails, permanent, instead of
    /// streaming on and silently skipping the changes in between, and writes no token.</summary>
    [SkippableFact]
    public async Task Poll_refuses_a_slot_another_reader_confirmed_past_the_stored_token()
    {
        const string sourceTable = "cdc_orders_scn_moved";
        const string sinkTable = "cdc_orders_synced_scn_moved";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        var ownerState = Path.Combine(_work, ".pz", "state", "sync-state.json");

        // The other store starts from a copy of the owner's token and polls twice with changes between, which
        // confirms the slot at its own (newer) token.
        var other = CopyProject("other");
        File.WriteAllText(Path.Combine(other, "pipelines", "orders_out.sql"),
            File.ReadAllText(Path.Combine(other, "pipelines", "orders_out.sql")).Replace(sinkTable, sinkTable + "_other"));
        Directory.CreateDirectory(Path.Combine(other, ".pz", "state"));
        File.Copy(ownerState, Path.Combine(other, ".pz", "state", "sync-state.json"));
        var otherSeen = new HashSet<string>();
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'four')");
        Assert.Equal(ExitCodes.Ok, RunOnce(otherSeen, projectDir: other).Exit);
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (5, 'five')");
        Assert.Equal(ExitCodes.Ok, RunOnce(otherSeen, projectDir: other).Exit);

        var ownerTokenBefore = await File.ReadAllBytesAsync(ownerState);
        var (exit, results) = RunOnce(seen);

        Assert.Equal(ExitCodes.NodeFailures, exit);
        var source = ByKind(results)["SourceLoad"];
        Assert.Equal("failed", source.GetProperty("status").GetString());
        var message = source.GetProperty("error").GetProperty("message").GetString()!;
        Assert.Contains($"replication slot 'pz_{SourceName}_{sourceTable}' was confirmed past this state store's position", message);
        Assert.Contains("--full-refresh", message);
        // its own slot first: a full refresh on the shared slot would drop the other reader's
        Assert.True(message.IndexOf("sync.slot", StringComparison.Ordinal) <
            message.IndexOf("--full-refresh", StringComparison.Ordinal));
        Assert.Contains("sync.slot", message);
        Assert.Equal(ownerTokenBefore, await File.ReadAllBytesAsync(ownerState));
    }

    /// <summary>The slot's only reader, run after run with changes between: its confirmed position never passes
    /// its own stored token, so the guard above never fires for it.</summary>
    [SkippableFact]
    public async Task A_single_owner_never_trips_the_moved_slot_guard()
    {
        const string sourceTable = "cdc_orders_scn_owner";
        const string sinkTable = "cdc_orders_synced_scn_owner";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        for (var run = 1; run <= 5; run++)
        {
            var (exit, results) = RunOnce(seen);
            Assert.Equal(ExitCodes.Ok, exit);
            Assert.Equal("success", ByKind(results)["SourceLoad"].GetProperty("status").GetString());
            await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values ({10 + run}, 'run-{run}')");
            await ExecuteAsync(admin, $"update public.{sourceTable} set name = 'run-{run}' where id = 1");
        }

        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
    }

    /// <summary>A first run whose sink fails records no token, so it must not leave its new slot behind (the next
    /// first run would refuse it): the run drops it, and the next run snapshots again and converges.</summary>
    [SkippableFact]
    public async Task First_run_whose_sink_fails_leaves_no_slot_and_the_next_run_snapshots_again()
    {
        const string sourceTable = "cdc_orders_scn_firstfail";
        const string sinkTable = "cdc_orders_synced_scn_firstfail";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        // A target whose `name` column has another type: schema_policy fail_on_change fails the sink after the
        // snapshot was read.
        await ExecuteAsync(admin, $"drop table if exists public.{sinkTable}");
        await ExecuteAsync(admin, $"create table public.{sinkTable} (id integer primary key, name integer)");
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        var (exit1, results1) = RunOnce(seen);
        Assert.Equal(ExitCodes.NodeFailures, exit1);
        Assert.Equal("success", ByKind(results1)["SourceLoad"].GetProperty("status").GetString());
        Assert.Equal("failed", ByKind(results1)["SinkWrite"].GetProperty("status").GetString());
        Assert.Null(await SlotAsync(admin, sourceTable));
        Assert.False(File.Exists(Path.Combine(_work, ".pz", "state", "sync-state.json")));

        await ExecuteAsync(admin, $"drop table public.{sinkTable}");
        var (exit2, _) = RunOnce(seen);
        Assert.Equal(ExitCodes.Ok, exit2);
        Assert.NotNull(await SlotAsync(admin, sourceTable));
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
    }

    /// <summary>`--full-refresh` with a stored token: the slot is this store's own, so it is dropped and recreated
    /// at a new consistent point, and the new token is the new slot's.</summary>
    [SkippableFact]
    public async Task Full_refresh_with_a_stored_token_recreates_the_slot()
    {
        const string sourceTable = "cdc_orders_scn_refresh";
        const string sinkTable = "cdc_orders_synced_scn_refresh";
        var admin = _fx.ConnectionString;

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        var slotBefore = await SlotAsync(admin, sourceTable);
        await ExecuteAsync(admin, $"insert into public.{sourceTable} (id, name) values (4, 'four')");

        var (exit, _) = RunOnce(seen, fullRefresh: true);

        Assert.Equal(ExitCodes.Ok, exit);
        var slotAfter = await SlotAsync(admin, sourceTable);
        Assert.NotNull(slotAfter);
        Assert.NotEqual(slotBefore, slotAfter);
        await AssertMirrorsAsync(admin, sourceTable, sinkTable);
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit); // the new token polls the new slot
    }

    /// <summary>`pz cdc drop` from a store with no position refuses and keeps the slot; `--force` drops it; and a
    /// store holding a token drops its own without being asked to force.</summary>
    [SkippableFact]
    public async Task Cdc_drop_needs_a_token_or_force()
    {
        const string sourceTable = "cdc_orders_scn_drop";
        const string sinkTable = "cdc_orders_synced_scn_drop";
        var admin = _fx.ConnectionString;
        var target = $"{SourceName}.{sourceTable}";

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);
        var seen = new HashSet<string>();
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);
        var dev = CopyProject("dev");

        var stderr = CaptureError(() => CliApp.Build().Parse(["cdc", "drop", "--project", dev, target]).Invoke(),
            out var refusedExit);
        Assert.Equal(ExitCodes.ConfigError, refusedExit);
        Assert.Contains("PZ0548", stderr);
        Assert.Contains($"no position for '{target}'", stderr);
        Assert.Contains($"pz cdc drop --force {target}", stderr);
        Assert.NotNull(await SlotAsync(admin, sourceTable));

        Assert.Equal(ExitCodes.Ok,
            CliApp.Build().Parse(["cdc", "drop", "--project", dev, target, "--force"]).Invoke());
        Assert.Null(await SlotAsync(admin, sourceTable));

        // No position and no slot: nothing anyone could lose, so a second drop is a no-op, not a refusal.
        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["cdc", "drop", "--project", dev, target]).Invoke());

        // The owner's token now points at a slot that is gone: a full refresh starts it over, then the owner's
        // own drop (it holds a token) needs no --force.
        Assert.Equal(ExitCodes.Ok, RunOnce(seen, fullRefresh: true).Exit);
        Assert.NotNull(await SlotAsync(admin, sourceTable));
        Assert.Equal(ExitCodes.Ok, CliApp.Build().Parse(["cdc", "drop", "--project", _work, target]).Invoke());
        Assert.Null(await SlotAsync(admin, sourceTable));
    }

    /// <summary>A token names the slot it was read from, so pointing `sync.slot` at another environment's slot
    /// does not make that slot this store's: the poll refuses naming both slots, a full refresh refuses the slot
    /// like a first run, and `pz cdc drop` refuses it without --force. The other environment's slot is untouched
    /// throughout.</summary>
    [SkippableFact]
    public async Task Changing_sync_slot_does_not_adopt_the_slot_it_now_names()
    {
        const string sourceTable = "cdc_orders_scn_slotmove";
        const string sinkTable = "cdc_orders_synced_scn_slotmove";
        const string otherSlot = "pz_other_env_slotmove";
        var admin = _fx.ConnectionString;
        var ownSlot = $"pz_{SourceName}_{sourceTable}";
        var target = $"{SourceName}.{sourceTable}";

        await SeedSourceAsync(admin, sourceTable, rows: 3);
        await CreatePublicationAsync(admin, sourceTable);
        await DropSlotAsync(admin, sourceTable);
        await ExecuteAsync(admin,
            $"select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = '{otherSlot}'");
        WriteProject(sourceTable, sinkTable, _fx.User, _fx.Password);

        var seen = new HashSet<string>();
        Assert.Equal(ExitCodes.Ok, RunOnce(seen).Exit);

        // Another environment reads the table through its own slot, into its own sink table.
        var other = CopyProject("other");
        UseSlot(other, otherSlot);
        File.WriteAllText(Path.Combine(other, "pipelines", "orders_out.sql"),
            File.ReadAllText(Path.Combine(other, "pipelines", "orders_out.sql")).Replace(sinkTable, sinkTable + "_other"));
        Assert.Equal(ExitCodes.Ok, RunOnce([], projectDir: other).Exit);
        var otherBefore = await SlotNamedAsync(admin, otherSlot);
        Assert.NotNull(otherBefore);

        UseSlot(_work, otherSlot);

        var (pollExit, pollResults) = RunOnce(seen);
        Assert.Equal(ExitCodes.NodeFailures, pollExit);
        var pollMessage = ByKind(pollResults)["SourceLoad"].GetProperty("error").GetProperty("message").GetString()!;
        Assert.Contains($"was read from replication slot '{ownSlot}'", pollMessage);
        Assert.Contains($"now reads replication slot '{otherSlot}'", pollMessage);

        var (refreshExit, refreshResults) = RunOnce(seen, fullRefresh: true);
        Assert.Equal(ExitCodes.NodeFailures, refreshExit);
        var refreshMessage = ByKind(refreshResults)["SourceLoad"].GetProperty("error").GetProperty("message").GetString()!;
        Assert.Contains($"replication slot '{otherSlot}' already exists", refreshMessage);
        Assert.Contains($"was read from replication slot '{ownSlot}', not from it", refreshMessage);

        var stderr = CaptureError(() => CliApp.Build().Parse(["cdc", "drop", "--project", _work, target]).Invoke(),
            out var dropExit);
        Assert.Equal(ExitCodes.ConfigError, dropExit);
        Assert.Contains("PZ0548", stderr);
        Assert.Contains($"read from replication slot '{ownSlot}'", stderr);

        Assert.Equal(otherBefore, await SlotNamedAsync(admin, otherSlot));
        await ExecuteAsync(admin, $"select pg_drop_replication_slot('{otherSlot}')");
        await DropSlotAsync(admin, sourceTable);
    }

    // ---- project + helpers ----

    // Points the project's cdc dataset at the named replication slot (`sync.slot`).
    private static void UseSlot(string projectDir, string slot)
    {
        var path = Path.Combine(projectDir, "connections.yml");
        var text = Regex.Replace(File.ReadAllText(path), @"(?m)^([ ]*)mode: cdc[ ]*$", "$1mode: cdc\n$1slot: " + slot);
        File.WriteAllText(path, text);
    }

    private static async Task<string?> SlotNamedAsync(string admin, string slot)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            "select plugin || ' restart=' || restart_lsn::text || ' flush=' || confirmed_flush_lsn::text " +
            "from pg_replication_slots where slot_name = @name", connection);
        command.Parameters.AddWithValue("name", slot);
        return (string?)await command.ExecuteScalarAsync().ConfigureAwait(false);
    }

    private static string CaptureError(Func<int> action, out int exit)
    {
        var stderr = new StringWriter();
        var original = Console.Error;
        Console.SetError(stderr);
        try
        {
            exit = action();
        }
        finally
        {
            Console.SetError(original);
        }

        return stderr.ToString();
    }

    /// <summary>A copy of the project's authored files (no .pz) in a sibling directory: a second state store
    /// reading the same server, standing in for another environment.</summary>
    private string CopyProject(string name)
    {
        var dir = _work + "-" + name;
        _extraDirs.Add(dir);
        foreach (var file in Directory.EnumerateFiles(_work, "*", SearchOption.AllDirectories)
                     .Where(f => !Path.GetRelativePath(_work, f).StartsWith(".pz", StringComparison.Ordinal)))
        {
            var dest = Path.Combine(dir, Path.GetRelativePath(_work, file));
            Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
            File.Copy(file, dest);
        }

        return dir;
    }

    private static async Task<string?> SlotAsync(string admin, string dataset)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(
            "select plugin || ' restart=' || restart_lsn::text || ' flush=' || confirmed_flush_lsn::text " +
            $"from pg_replication_slots where slot_name = 'pz_{SourceName}_{dataset}'", connection);
        return (string?)await command.ExecuteScalarAsync().ConfigureAwait(false);
    }

    private static async Task<long> SlotCountAsync(string admin)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand("select count(*) from pg_replication_slots", connection);
        return (long)(await command.ExecuteScalarAsync().ConfigureAwait(false))!;
    }

    private void WriteProject(string sourceTable, string sinkTable, string sinkUser, string sinkPassword,
        bool withCheck = false)
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        if (withCheck)
        {
            // `pz test` runs only checks and what they need; a check on the sink's pipeline pulls in the cdc read.
            Directory.CreateDirectory(Path.Combine(_work, "pipelines", "configs"));
            File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "orders_out.yml"),
                "pipeline: orders_out\nchecks:\n  - unique: [id]\n");
        }

        File.WriteAllText(Path.Combine(_work, "project.yml"), """
            name: cdc_e2e
            version: 0.1.0
            connectors:
              - package: Pz.Connector.Postgres
                version: 0.1.0
            engine:
              threads: 2
            """);

        File.WriteAllText(Path.Combine(_work, "pipelines", "orders_out.sql"),
            $"INSERT INTO {{{{ sink('{SinkName}', '{sinkTable}', strategy: 'merge', keys: ['id'], " +
            $"on_delete: 'delete', schema_policy: 'fail_on_change') }}}}\nselect id, name\n" +
            $"from {{{{ source('{SourceName}', '{sourceTable}') }}}}\n");

        _sourceBlock = $"""
            {SourceName}:
              connector: postgres
              host: {_fx.Host}
              port: {_fx.Port}
              database: {_fx.Database}
              user: {_fx.User}
              password: {_fx.Password}
              entities:
                {sourceTable}:
                  read:
                    sync:
                      mode: cdc
            """;

        WriteSink(sinkTable, sinkUser, sinkPassword);
    }

    private void WriteSink(string sinkTable, string sinkUser, string sinkPassword)
    {
        File.WriteAllText(Path.Combine(_work, "connections.yml"), _sourceBlock + "\n\n" + $"""
            {SinkName}:
              connector: postgres
              host: {_fx.Host}
              port: {_fx.Port}
              database: {_fx.Database}
              user: {sinkUser}
              password: {sinkPassword}
            """);
    }

    private (int Exit, JsonDocument Results) RunOnce(HashSet<string> seenRunDirs, bool fullRefresh = false,
        string? projectDir = null, string verb = "run")
    {
        projectDir ??= _work;
        var args = fullRefresh
            ? new[] { verb, "--project", projectDir, "--full-refresh" }
            : new[] { verb, "--project", projectDir };
        var exit = CliApp.Build().Parse(args).Invoke();

        var runsDir = Path.Combine(projectDir, ".pz", "runs");
        var newDir = Directory.EnumerateDirectories(runsDir).Single(d => seenRunDirs.Add(d));
        var resultsPath = Path.Combine(newDir, "run_results.json");
        Assert.True(File.Exists(resultsPath));
        return (exit, JsonDocument.Parse(File.ReadAllBytes(resultsPath)));
    }

    private static Dictionary<string, JsonElement> ByKind(JsonDocument results)
    {
        var byKind = new Dictionary<string, JsonElement>();
        foreach (var node in results.RootElement.GetProperty("nodes").EnumerateArray())
        {
            byKind[node.GetProperty("kind").GetString()!] = node;
        }

        return byKind;
    }

    private static async Task SeedSourceAsync(string admin, string table, int rows)
    {
        await ExecuteAsync(admin, $"drop table if exists public.{table} cascade");
        await ExecuteAsync(admin, $"create table public.{table} (id integer primary key, name text not null)");
        await ExecuteAsync(admin,
            $"insert into public.{table} (id, name) select i, 'row-' || i from generate_series(1, {rows}) i");
    }

    private static async Task CreatePublicationAsync(string admin, string table)
    {
        await ExecuteAsync(admin, $"drop publication if exists {Publication}");
        await ExecuteAsync(admin, $"create publication {Publication} for table public.{table}");
    }

    private static Task DropSlotAsync(string admin, string dataset) =>
        ExecuteAsync(admin,
            $"select pg_drop_replication_slot(slot_name) from pg_replication_slots " +
            $"where slot_name = 'pz_{SourceName}_{dataset}'");

    private static async Task ExecuteAsync(string connectionString, string sql)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    private static async Task<long> CountAsync(string admin, string table)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand($"select count(*) from public.{table}", connection);
        return (long)(await command.ExecuteScalarAsync().ConfigureAwait(false))!;
    }

    // Independent oracle: order-insensitive digest of (id, name) read via plain ADO.NET, asserted equal
    // between the source table and the sink table -- so a match proves byte-for-byte the same row set.
    private static async Task AssertMirrorsAsync(string admin, string sourceTable, string sinkTable)
    {
        var (srcCount, srcDigest) = await DigestAsync(admin, sourceTable);
        var (sinkCount, sinkDigest) = await DigestAsync(admin, sinkTable);
        Assert.Equal(srcCount, sinkCount);
        Assert.Equal(srcDigest, sinkDigest);
    }

    private static async Task<(long Count, string Digest)> DigestAsync(string admin, string table)
    {
        await using var connection = new NpgsqlConnection(admin);
        await connection.OpenAsync().ConfigureAwait(false);
        await using var command = new NpgsqlCommand($"select id, name from public.{table}", connection);
        await using var reader = await command.ExecuteReaderAsync().ConfigureAwait(false);

        var rows = new List<string>();
        while (await reader.ReadAsync().ConfigureAwait(false))
        {
            var id = reader.GetInt32(0).ToString(CultureInfo.InvariantCulture);
            var name = reader.IsDBNull(1) ? "<NULL>" : reader.GetString(1);
            rows.Add($"{id}{name}");
        }

        rows.Sort(StringComparer.Ordinal);
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', rows)));
        return (rows.Count, Convert.ToHexString(digest));
    }

    /// <summary>One <c>wal_level=logical</c> Testcontainers postgres for the whole class -- mirrors
    /// <c>PostgresCdcContainerFixture</c>. The bootstrap superuser has REPLICATION, so the only cdc
    /// prerequisite each test arranges itself is the publication.</summary>
    public sealed class CdcPostgresFixture : IAsyncLifetime
    {
        private PostgreSqlContainer? _container;

        public string Host { get; private set; } = "";

        public int Port { get; private set; }

        public string Database { get; private set; } = "";

        public string User { get; private set; } = "";

        public string Password { get; private set; } = "";

        public string ConnectionString { get; private set; } = "";

        public async Task InitializeAsync()
        {
            if (!DockerFacts.IsAvailable || !DockerFacts.CanProvide("postgres:16-alpine"))
            {
                return;
            }

            _container = new PostgreSqlBuilder("postgres:16-alpine")
                .WithDatabase("pz")
                .WithUsername("pz")
                .WithPassword("pz")
                .WithCommand("-c", "wal_level=logical")
                .Build();
            await _container.StartAsync().ConfigureAwait(false);

            ConnectionString = _container.GetConnectionString();
            var csb = new NpgsqlConnectionStringBuilder(ConnectionString);
            Host = csb.Host!;
            Port = csb.Port;
            Database = csb.Database!;
            User = csb.Username!;
            Password = csb.Password!;
        }

        public async Task DisposeAsync()
        {
            if (_container is not null)
            {
                await _container.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
