using Pz.Diagnostics.Rendering;
using Pz.Cli.Rendering;
using Pz.Core.Model;
using Pz.Engine.Artifacts;
using Pz.Engine.State;
using Pz.Host;

namespace Pz.Cli;

/// <summary><see cref="StateStores"/> as the CLI consumes them: the same seams, with the SQL event sink
/// wrapped in the console-side <see cref="IEventRenderer"/> the run path fans events into.</summary>
internal sealed record StateBackends(
    WatermarkStore Watermarks,
    SchemaBaselineStore Schemas,
    SyncStateStore SyncState,
    IRunArtifactStore Artifacts,
    IEventRenderer? EventSink,
    string Description,
    Action EnsureSchema,
    Action RequireCurrentSchema);

/// <summary>Resolves state through <see cref="PzHost"/> and adds the one thing Host does not own: the
/// <see cref="SqlEventRenderer"/> around the event sink.</summary>
internal static class StateBackendFactory
{
    public static StateBackends Create(PzProject project, string projectDir, TimeProvider time, string? runId = null,
        CancellationToken ct = default) =>
        Wrap(new PzHost(new HostOptions(time)).OpenState(project, projectDir, runId, ct));

    public static StateBackends Create(StateConfig state, string projectName,
        IReadOnlyList<ConnectionDef> connections, string projectDir, TimeProvider time, string? runId = null,
        CancellationToken ct = default) =>
        Wrap(new PzHost(new HostOptions(time)).OpenState(state, projectName, connections, projectDir, runId, ct));

    private static StateBackends Wrap(StateStores stores) => new(
        stores.Watermarks, stores.Schemas, stores.SyncState, stores.Artifacts,
        stores.Events is { } events ? new SqlEventRenderer(events) : null,
        stores.Description, stores.EnsureSchema, stores.RequireCurrentSchema);
}
