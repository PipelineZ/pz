using Pz.Core.Model;
using Pz.Engine.Execution;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.ProcessHosting;

namespace Pz.Host;

/// <summary>What a <see cref="PzHost"/> is built over. <see cref="Time"/> null means
/// <see cref="TimeProvider.System"/>.</summary>
public sealed record HostOptions(TimeProvider? Time = null);

/// <summary>How the connector registry is opened. <see cref="NoLockCheck"/> skips pz.lock.json drift
/// verification; <see cref="RunId"/> scopes out-of-process connectors' sockets to the run directory (null
/// gets a temp root the lease owns and deletes); <see cref="Telemetry"/> is what spawned connectors receive
/// in their handshake (null means none, tagged with <see cref="RunId"/>); <see cref="ConnectorLog"/>
/// receives each process-hosted connector's log as <c>(connection, level, message)</c>, null drops them.</summary>
public sealed record RegistryOptions(
    bool NoLockCheck = false, string? RunId = null,
    HostTelemetry? Telemetry = null,
    Action<string, string, string>? ConnectorLog = null);

/// <summary>A connector registry and the connector hosts it spawned. Disposing the lease shuts those
/// hosts down and removes the temp socket root made for them; <see cref="Hosts"/> is null when every
/// declared connector is builtin.</summary>
public sealed class RegistryLease : IAsyncDisposable
{
    internal RegistryLease(ConnectorRegistry registry, ConnectorHosts? hosts)
    {
        Registry = registry;
        Hosts = hosts;
    }

    public ConnectorRegistry Registry { get; }

    public ConnectorHosts? Hosts { get; }

    public void Deconstruct(out ConnectorRegistry registry, out ConnectorHosts? hosts)
    {
        registry = Registry;
        hosts = Hosts;
    }

    public ValueTask DisposeAsync() => Hosts?.DisposeAsync() ?? ValueTask.CompletedTask;
}

/// <summary>The composition root the CLI and the MCP server share: connector registry construction and
/// state-backend resolution. Not sealed so a test can swap the registry seam.</summary>
public class PzHost
{
    private readonly TimeProvider _time;

    public PzHost(HostOptions? options = null) => _time = options?.Time ?? TimeProvider.System;

    /// <summary>Builtins plus the restored external connectors (drift check, PZ0360 runtime check, PCP host
    /// spawn). Throws <see cref="Pz.Core.Validation.PzValidationException"/> on lock/host problems. The
    /// <c>--no-lock-check</c> and PCP <c>warn</c> advisories are written to stderr as
    /// <c>warning: ...</c>.</summary>
    public virtual async Task<RegistryLease> OpenRegistryAsync(
        PzProject project, string projectDir, RegistryOptions? options, CancellationToken ct)
    {
        options ??= new RegistryOptions();
        var (registry, hosts) = await ConnectorRegistryFactory.CreateAsync(
            project, projectDir, options.NoLockCheck, ct, options.RunId, options.Telemetry, options.ConnectorLog)
            .ConfigureAwait(false);
        return new RegistryLease(registry, hosts);
    }

    /// <summary>The state seams for a loaded project. <paramref name="runId"/> binds the SQL event sink;
    /// without one <see cref="StateStores.Events"/> is null. <paramref name="ct"/> is captured once by an
    /// HTTP state endpoint.</summary>
    public StateStores OpenState(
        PzProject project, string projectDir, string? runId = null, CancellationToken ct = default) =>
        StateStoreFactory.Create(project, projectDir, _time, runId, ct);

    /// <summary>The same composition from just the state config, for verbs that must not load a whole
    /// project to reach the state store (`pz state`, `pz runs`, `pz clean`).</summary>
    public StateStores OpenState(
        StateConfig state, string projectName, IReadOnlyList<ConnectionDef> connections, string projectDir,
        string? runId = null, CancellationToken ct = default) =>
        StateStoreFactory.Create(state, projectName, connections, projectDir, _time, runId, ct);
}
