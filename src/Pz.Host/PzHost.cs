using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Diagnostics.Otel;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Host.Policy;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.ProcessHosting;

namespace Pz.Host;

/// <summary>What a <see cref="PzHost"/> is built over. <see cref="Time"/> null means
/// <see cref="TimeProvider.System"/>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record HostOptions(TimeProvider? Time = null)
{
    /// <summary>The policy environment sessions of this host evaluate when <see cref="OpenOptions.Environment"/> names
    /// none (then <c>PZ_ENV</c>, then <c>default</c>).</summary>
    public string? Environment { get; init; }

    /// <summary>Test seam: replaces <see cref="PzHost.OpenRegistryAsync"/>'s construction so a test can make
    /// the registry throw or return a fake. Internal on purpose; production code never sets it.</summary>
    internal Func<PzProject, string, RegistryOptions?, CancellationToken, Task<RegistryLease>>? RegistryFactory { get; init; }

    /// <summary>Test seam: wraps the state seams every <see cref="PzHost.OpenState(PzProject, string, string?, CancellationToken)"/>
    /// hands out, so a test can record the order a run writes its artifacts in.</summary>
    internal Func<StateStores, StateStores>? StateDecorator { get; init; }
}

/// <summary>How the connector registry is opened. <see cref="NoLockCheck"/> skips pz.lock.json drift
/// verification; <see cref="RunId"/> scopes out-of-process connectors' sockets to the run directory (null
/// gets a temp root the lease owns and deletes); <see cref="Telemetry"/> is what spawned connectors receive
/// in their handshake (null means none, tagged with <see cref="RunId"/>); <see cref="ConnectorLog"/>
/// receives each process-hosted connector's log as <c>(connection, level, message)</c>, null drops them;
/// <see cref="OnMessage"/> receives the <see cref="HostMessageKind.Advisory"/> messages (the
/// <c>--no-lock-check</c> notice, a connector package's own <c>warn</c>) as they happen, null drops them.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RegistryOptions(
    bool NoLockCheck = false, string? RunId = null,
    HostTelemetry? Telemetry = null,
    Action<string, string, string>? ConnectorLog = null,
    Action<HostMessage>? OnMessage = null);

/// <summary>A connector registry and the connector hosts it spawned. Disposing the lease shuts those
/// hosts down and removes the temp socket root made for them; <see cref="Hosts"/> is null when every
/// declared connector is builtin.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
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
/// state-backend resolution, project open/compile/validate/plan. It never writes to the console: what a
/// front end must tell its user arrives as <see cref="HostMessage"/>s.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed partial class PzHost
{
    private readonly TimeProvider _time;
    private readonly Func<PzProject, string, RegistryOptions?, CancellationToken, Task<RegistryLease>>? _registryFactory;
    private readonly Func<StateStores, StateStores>? _stateDecorator;
    private readonly string? _environment;

    public PzHost(HostOptions? options = null)
    {
        _environment = options?.Environment;
        _time = options?.Time ?? TimeProvider.System;
        _registryFactory = options?.RegistryFactory;
        _stateDecorator = options?.StateDecorator;
    }

    internal TimeProvider Time => _time;

    /// <summary>Loads the project (never compiles). The environment is snapshotted here. A
    /// <see cref="PzValidationException"/> from the loader becomes <see cref="HostResult{T}.Errors"/>, after
    /// <see cref="OpenOptions.RewriteLoadError"/> has seen each error; any other exception propagates.</summary>
    public HostResult<ProjectSession> Open(string projectDir, OpenOptions? options = null)
    {
        var (overlayScope, overlayError) = ProjectOverlay.Apply(options?.Overlay, projectDir);
        if (overlayError is not null)
        {
            return new HostResult<ProjectSession>(null, [DiagnosticMapper.From(overlayError)], []);
        }

        using (overlayScope)
        {
            return OpenCore(projectDir, options, isOverlay: ProjectFiles.OverlayActive);
        }
    }

    private HostResult<ProjectSession> OpenCore(string projectDir, OpenOptions? options, bool isOverlay)
    {
        var phases = options?.RecordPhases == true ? new RunPhaseClock(TimeProvider.System) : null;
        try
        {
            // Recording, so a run knows which environment values the project took (its secrets).
            RecordingEnvironment env;
            PzProject project;
            // The machine's environment: what the saved project reads, and what selects the policy scope (PZ_ENV).
            var machineEnv = ProjectSession.SnapshotEnvironment();
            using (phases?.Begin(RunPhaseClock.Load))
            {
                // Unsaved buffers never see the real environment: an env() or ${NAME} in them renders as a placeholder,
                // so no value of this machine can surface in a compile error, a plan or a listing.
                env = new RecordingEnvironment(isOverlay
                    ? new PermissiveEnvironment()
                    : machineEnv);
                project = ProjectLoader.Load(projectDir, env, options?.VarOverrides);
                project = OverlayPosture.Pin(project, projectDir, env, out var postureChanged);
                if (postureChanged)
                {
                    options?.OnMessage?.Invoke(new HostMessage(HostMessageKind.Notice, OverlayPosture.Notice));
                }

                if (!StateUrlOverride.TryApply(project, options?.StateUrl, env, out project, out var stateUrlError))
                {
                    return new HostResult<ProjectSession>(null, [], [], Usage: stateUrlError);
                }
            }

            var policyErrors = new List<PzError>();
            // policy.yml as saved: an unsaved buffer never changes who may do what.
            PolicyScope policy;
            string? policyNotice;
            using (ProjectFiles.Use(null))
            {
                policy = PolicyScopes.Resolve(
                    projectDir, options?.Environment ?? _environment, options?.Actor, machineEnv, policyErrors, out policyNotice);
            }

            if (policyErrors.Count > 0)
            {
                return new HostResult<ProjectSession>(null, DiagnosticMapper.From(policyErrors), []);
            }

            if (policyNotice is not null)
            {
                options?.OnMessage?.Invoke(new HostMessage(HostMessageKind.Notice, policyNotice));
            }

            return new HostResult<ProjectSession>(
                new ProjectSession(this, project, projectDir, env, options?.OnMessage, phases)
                {
                    Policy = policy,
                    IsOverlay = isOverlay,
                }, [], []);
        }
        catch (PzValidationException ex)
        {
            IReadOnlyList<PzError> errors = options?.RewriteLoadError is { } rewrite
                ? [.. ex.Errors.Select(rewrite)]
                : ex.Errors;
            return new HostResult<ProjectSession>(null, DiagnosticMapper.From(errors), [], ex.IsFatal);
        }
    }

    /// <summary>The first run directory a live process owns, or null when none: the <see cref="RunDirLock"/> probe
    /// `pz clean` and `pz state` use. The OS releases the lock on exit, SIGKILL included, so a crashed run never
    /// reads as live. What a caller does about a live run is its own policy (the MCP server refuses to start
    /// another, as no operator is there to arbitrate).</summary>
    public static string? FindLiveRunDir(string projectDir)
    {
        var runsDir = Path.Combine(projectDir, ".pz", "runs");
        if (!Directory.Exists(runsDir))
        {
            return null;
        }

        foreach (var dir in Directory.EnumerateDirectories(runsDir).OrderBy(d => d, StringComparer.Ordinal))
        {
            if (!RunDirLock.IsFree(dir))
            {
                return dir;
            }
        }

        return null;
    }

    /// <summary>Builtins plus the restored external connectors (drift check, PZ0360 runtime check, PCP host
    /// spawn). Throws <see cref="PzValidationException"/> on lock/host problems. The
    /// <c>--no-lock-check</c> and PCP <c>warn</c> advisories go to <see cref="RegistryOptions.OnMessage"/>.</summary>
    public async Task<RegistryLease> OpenRegistryAsync(
        PzProject project, string projectDir, RegistryOptions? options, CancellationToken ct)
    {
        if (_registryFactory is not null)
        {
            return await _registryFactory(project, projectDir, options, ct).ConfigureAwait(false);
        }

        options ??= new RegistryOptions();
        var (registry, hosts) = await ConnectorRegistryFactory.CreateAsync(
            project, projectDir, options.NoLockCheck, ct, options.RunId, options.Telemetry, options.ConnectorLog,
            options.OnMessage)
            .ConfigureAwait(false);
        return new RegistryLease(registry, hosts);
    }

    /// <summary>The state seams for a loaded project. <paramref name="runId"/> binds the SQL event sink;
    /// without one <see cref="StateStores.Events"/> is null. <paramref name="ct"/> is captured once by an
    /// HTTP state endpoint.</summary>
    public StateStores OpenState(
        PzProject project, string projectDir, string? runId = null, CancellationToken ct = default) =>
        Decorated(StateStoreFactory.Create(project, projectDir, _time, runId, ct));

    /// <summary>The same composition from just the state config, for verbs that must not load a whole
    /// project to reach the state store (`pz state`, `pz runs`, `pz clean`).</summary>
    public StateStores OpenState(
        StateConfig state, string projectName, IReadOnlyList<ConnectionDef> connections, string projectDir,
        string? runId = null, CancellationToken ct = default) =>
        Decorated(StateStoreFactory.Create(state, projectName, connections, projectDir, _time, runId, ct));

    private StateStores Decorated(StateStores stores) => _stateDecorator?.Invoke(stores) ?? stores;
}
