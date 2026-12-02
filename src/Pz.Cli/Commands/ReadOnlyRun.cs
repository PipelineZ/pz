using Pz.Core.Dag;
using Pz.Core.Model;

namespace Pz.Cli.Commands;

/// <summary>What a run that must change nothing outside itself (`pz test`, `pz preview --fresh`) does to the
/// DAG before it executes.</summary>
internal static class ReadOnlyRun
{
    /// <summary>A cdc dataset read as a plain snapshot: no replication slot is opened, created, dropped or
    /// confirmed, and no change window is read. Node ids are kept, so a selection made on the compiled DAG still
    /// applies. Downstream columns are unchanged, since the cdc collapse strips the change-row header.</summary>
    internal static CompiledDag AsSnapshots(CompiledDag dag) => dag with
    {
        Nodes = [.. dag.Nodes.Select(n => n.Definition is SourceDatasetDef { Dataset.SyncMode.Mode: SyncMode.Cdc } def
            ? n with { Definition = def with { Dataset = def.Dataset with { SyncMode = null } } }
            : n)],
    };
}
