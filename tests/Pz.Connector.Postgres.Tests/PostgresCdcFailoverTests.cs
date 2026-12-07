using Apache.Arrow;
using Npgsql;
using NpgsqlTypes;
using Pz.Connectors.Abstractions;
using Pz.TestSupport;
using Testcontainers.PostgreSql;

namespace Pz.Connector.Postgres.Tests;

/// <summary>A Postgres CDC position across a real timeline switch. The test owns its container: it turns the
/// server into a standby (standby.signal, restart) and promotes it, which starts timeline 2 with a real history
/// file while the logical slot survives, as after a failover to a replica.</summary>
public sealed class PostgresCdcFailoverTests : IAsyncLifetime
{
    private PostgreSqlContainer? _container;

    public PostgresCdcFailoverTests()
    {
        DockerFacts.SkipUnlessDocker();
        DockerFacts.SkipUnlessImage(PostgresTestImage.Name);
    }

    public async Task InitializeAsync()
    {
        _container = new PostgreSqlBuilder(PostgresTestImage.Name)
            .WithDatabase("pz").WithUsername("pz").WithPassword("pz")
            .WithCommand("-c", "wal_level=logical")
            .Build();
        await _container.StartAsync();
    }

    public async Task DisposeAsync()
    {
        if (_container is not null) await _container.DisposeAsync();
    }

    private string ConnectionString => _container!.GetConnectionString();

    private ConnectorConfig Config
    {
        get
        {
            var csb = new NpgsqlConnectionStringBuilder(ConnectionString);
            return new ConnectorConfig(new Dictionary<string, object?>
            {
                ["host"] = csb.Host, ["port"] = csb.Port, ["database"] = csb.Database,
                ["user"] = csb.Username, ["password"] = csb.Password,
            });
        }
    }

    [SkippableFact]
    public async Task A_position_survives_a_failover_that_kept_it_and_a_forked_one_is_refused()
    {
        await ExecuteAsync("create table public.orders (id int primary key, name text)");
        await ExecuteAsync("insert into public.orders values (1, 'one'), (2, 'two')");
        await ExecuteAsync("create publication pz_pg for table public.orders");
        var slot = PostgresCdc.SlotName(Snapshot("orders"));

        string t1;
        await using (var source = await ((ISourceConnector)new PostgresConnector()).OpenAsync(Config, CancellationToken.None))
        {
            var t0 = await SnapshotAsync(source, "orders");
            Assert.Matches("#tl1\\.0{16}\\.[0-9]+$", t0);
            await ExecuteAsync("insert into public.orders values (3, 'three')");
            var (run1, token1) = await PollAsync(source, "orders", t0);
            Assert.Equal([3], run1);
            t1 = token1!;
        }

        var (systemId, switchPoint) = await FailOverAsync();
        Assert.True(PostgresCdc.ParseToken(t1).Lsn <= switchPoint, "the position was on the shared history");
        var tl1 = new CdcOrigin(systemId, CdcTimeline.Initial);
        Assert.Equal(tl1, PostgresCdc.ParseToken(t1).Origin);
        var tl2Suffix = $"#tl2.{PostgresCdc.FormatLsn(switchPoint)}.{systemId}";

        await using (var source = await ((ISourceConnector)new PostgresConnector()).OpenAsync(Config, CancellationToken.None))
        {
            // Nothing new since the failover: no rows, and the token stays: its position is timeline 1's WAL, and a
            // later branch from timeline 1 (a failback) must still accept it.
            var (idle, unchanged) = await PollAsync(source, "orders", t1);
            Assert.Empty(idle);
            Assert.Null(unchanged);

            // A change on the new timeline is delivered once, and the next token carries the new timeline.
            await ExecuteAsync("insert into public.orders values (4, 'four')");
            var (run2, t2) = await PollAsync(source, "orders", t1);
            Assert.Equal([4], run2);
            Assert.EndsWith(tl2Suffix, t2, StringComparison.Ordinal);
            var (run3, t3) = await PollAsync(source, "orders", t2!);
            Assert.Empty(run3);
            Assert.Null(t3);

            var flushBefore = await ScalarAsync($"select confirmed_flush_lsn::text from pg_replication_slots where slot_name = '{slot}'");

            // A position past the switch point on timeline 1: the server's history forked before it.
            var forked = PostgresCdc.FormatToken(PostgresCdc.ParseToken(t2!).Lsn, slot, tl1);
            var refused = await Assert.ThrowsAsync<PzConnectorException>(() => PollAsync(source, "orders", forked));
            Assert.False(refused.IsTransient);
            Assert.Contains("history does not contain this state store's position", refused.Message, StringComparison.Ordinal);
            Assert.Contains("left timeline 1", refused.Message, StringComparison.Ordinal);
            Assert.Contains("empty those tables, then run with `--full-refresh`", refused.Message, StringComparison.Ordinal);

            // A timeline 2 that began elsewhere: another history with the same number.
            var sibling = PostgresCdc.FormatToken(PostgresCdc.ParseToken(t2!).Lsn, slot,
                tl1 with { Timeline = new CdcTimeline(2, (NpgsqlLogSequenceNumber)((ulong)switchPoint - 8)) });
            var other = await Assert.ThrowsAsync<PzConnectorException>(() => PollAsync(source, "orders", sibling));
            Assert.Contains("another history with the same number", other.Message, StringComparison.Ordinal);

            // The same position read on another cluster.
            var elsewhere = PostgresCdc.FormatToken(
                PostgresCdc.ParseToken(t2!).Lsn, slot, PostgresCdc.ParseToken(t2!).Origin!.Value with { SystemId = systemId + 1 });
            var cluster = await Assert.ThrowsAsync<PzConnectorException>(() => PollAsync(source, "orders", elsewhere));
            Assert.Contains("another cluster", cluster.Message, StringComparison.Ordinal);

            Assert.Equal(flushBefore,
                await ScalarAsync($"select confirmed_flush_lsn::text from pg_replication_slots where slot_name = '{slot}'"));

            // A snapshot taken on the new timeline carries it, and its first poll works.
            await ExecuteAsync("create table public.items (id int primary key, name text)");
            await ExecuteAsync("insert into public.items values (1, 'one')");
            await ExecuteAsync("alter publication pz_pg add table public.items");
            var s0 = await SnapshotAsync(source, "items");
            Assert.EndsWith(tl2Suffix, s0, StringComparison.Ordinal);
            await ExecuteAsync("insert into public.items values (2, 'two')");
            var (items, _) = await PollAsync(source, "items", s0);
            Assert.Equal([2], items);
        }
    }

    // Standby, then promote: timeline 2 begins at the returned switch point.
    private async Task<(ulong SystemId, NpgsqlLogSequenceNumber SwitchPoint)> FailOverAsync()
    {
        var touch = await _container!.ExecAsync(
            ["sh", "-c", "touch \"$PGDATA/standby.signal\" && chown postgres:postgres \"$PGDATA/standby.signal\""]);
        Assert.Equal(0, touch.ExitCode);
        await _container.StopAsync();
        await _container.StartAsync();
        await WaitAsync(async () => await ScalarAsync("select pg_is_in_recovery()::text") == "true");
        await ExecuteAsync("select pg_promote()");
        await WaitAsync(async () => await ScalarAsync("select pg_is_in_recovery()::text") == "false");

        await using var replication = new Npgsql.Replication.LogicalReplicationConnection(ConnectionString);
        await replication.Open();
        var (current, history) = await PostgresCdc.ReadTimelineAsync(replication, CancellationToken.None);
        Assert.Equal(2u, current.Timeline.Id);
        return (current.SystemId, Assert.Single(history).SwitchPoint);
    }

    private static async Task WaitAsync(Func<Task<bool>> condition)
    {
        for (var i = 0; i < 120; i++)
        {
            try
            {
                if (await condition()) return;
            }
            catch (NpgsqlException)
            {
                // still starting
            }

            await Task.Delay(500);
        }

        throw new TimeoutException("postgres did not reach the expected state");
    }

    private static DatasetSpec Snapshot(string table) =>
        new("pg", table, new Dictionary<string, object?>()) { ChangeCapture = true, PriorSyncState = null };

    private static DatasetSpec Poll(string table, string prior) =>
        new("pg", table, new Dictionary<string, object?> { ["poll_idle_timeout"] = "2s" })
        {
            ChangeCapture = true, PriorSyncState = prior,
        };

    private static async Task<string> SnapshotAsync(ISource source, string table)
    {
        var partition = Assert.Single(await source.PlanReadAsync(Snapshot(table), ReadHints.None, CancellationToken.None));
        await foreach (var b in partition.ReadAsync(BatchOptions.Default, CancellationToken.None)) b.Dispose();
        Assert.True(((ISyncStatePartition)partition).TryGetSyncStateCandidate(out var token));
        return token!;
    }

    private static async Task<(List<int> Ids, string? Token)> PollAsync(ISource source, string table, string prior)
    {
        var partition = Assert.Single(await source.PlanReadAsync(Poll(table, prior), ReadHints.None, CancellationToken.None));
        var ids = new List<int>();
        await foreach (var b in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            var id = (Int32Array)b.Column(3);
            for (var i = 0; i < b.Length; i++) ids.Add(id.GetValue(i)!.Value);
            b.Dispose();
        }

        return (ids, ((ISyncStatePartition)partition).TryGetSyncStateCandidate(out var token) ? token : null);
    }

    private async Task ExecuteAsync(string sql)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<string?> ScalarAsync(string sql)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return (await cmd.ExecuteScalarAsync())?.ToString();
    }
}
