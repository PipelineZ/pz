using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Cli.Commands;

/// <summary>After sync-state advancement: drops the change-capture state (a Postgres replication slot) that a
/// cdc snapshot created in this run when the store did not end up holding that snapshot's token, because a sink
/// failed, a check or drift gate failed the read, or the write itself failed. A first run never drops a slot it
/// finds (it may be another store's), so a slot left behind here would make every later run refuse; with it gone,
/// the next run snapshots again (or, after a full refresh that kept its old token, reports the missing slot).
/// Only state that exists is dropped: a snapshot that dropped its own slot, and a connector that creates no
/// server-side state (SQL Server reads the database's own cdc tables), leave nothing to do and print nothing.
/// Best-effort: each failure is a notice naming the slot and the command that removes it.</summary>
internal static class CdcSnapshotCleanup
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(30);

    internal static async Task DropUncommittedAsync(CompiledDag dag, IReadOnlyDictionary<NodeId, string> snapshots,
        SyncStateStore syncState, ConnectorRegistry registry, Action<string> notice)
    {
        foreach (var (nodeId, token) in snapshots.OrderBy(pair => pair.Key.Value, StringComparer.Ordinal))
        {
            if (dag.Nodes.FirstOrDefault(n => n.Id == nodeId)?.Definition is not SourceDatasetDef def)
            {
                continue;
            }

            // SQL Server's change capture is the database's own; a snapshot of it creates nothing to drop.
            if (string.Equals(def.Source.Connector, "sqlserver", StringComparison.Ordinal))
            {
                continue;
            }

            var key = SyncStateStore.Key(def.Source.Name, def.Dataset.Name);
            try
            {
                // The store holding exactly this token means the slot is now the store's own: keep it.
                if (string.Equals(syncState.Get(key, notice)?.Token, token, StringComparison.Ordinal))
                {
                    continue;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Unknown whether the token persisted: dropping a slot the store now points at would lose data,
                // so leave it.
                notice($"could not read the sync state for '{key}' ({MessageRedaction.Redact(ex)}), so the " +
                    "replication slot its snapshot created in this run is kept; if the next run refuses it, " +
                    $"drop it with `pz cdc drop --force {key}`");
                continue;
            }

            string? slot = null;
            // Its own deadline, not the run's token: the first stop signal cancels that, and finalization must
            // still clean up after itself.
            using var deadline = new CancellationTokenSource(Deadline);
            try
            {
                if (!registry.TryGetSource(def.Source.Connector, out var connector))
                {
                    continue;
                }

                await using var opened = await connector.OpenAsync(registry.ConfigFor(def.Source), deadline.Token);
                if (opened is not IChangeCaptureAdmin admin)
                {
                    continue;
                }

                var spec = SpecBuilder.ForSourceLoad(def);
                var status = await admin.GetChangeCaptureStatusAsync(spec, deadline.Token);
                if (status.Exists != true)
                {
                    continue;
                }

                slot = status.PositionName;
                await admin.DropChangeCaptureStateAsync(spec, deadline.Token);
                notice($"dropped replication slot '{slot}' for '{key}': this run's snapshot was not committed, " +
                    "so the next run snapshots again");
            }
            catch (Exception ex)
            {
                var named = slot is null ? "the replication slot" : $"replication slot '{slot}'";
                notice($"could not drop {named} that this run's uncommitted snapshot of '{key}' created " +
                    $"({MessageRedaction.Redact(ex)}); the next run will refuse it until it is dropped: " +
                    $"`pz cdc drop --force {key}`");
            }
        }
    }
}
