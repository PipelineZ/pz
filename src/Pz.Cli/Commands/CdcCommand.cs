using Pz.Host;
using System.CommandLine;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Execution;
using Pz.Engine.State;

namespace Pz.Cli.Commands;

/// <summary>`pz cdc status` and `pz cdc drop` -- where a cdc dataset's server-side change-capture state is
/// inspected or torn down on request (the run path calls <see cref="IChangeCaptureAdmin"/> only to drop a slot
/// its own uncommitted snapshot created, see <see cref="CdcSnapshotCleanup"/>). Loads the project via the same load phase
/// every other verb uses (no DAG compile needed -- neither verb touches pipelines/sinks), builds
/// <see cref="DatasetSpec"/> the exact same way <see cref="SpecBuilder.ForSourceLoad(SourceDatasetDef)"/>
/// does for a real run, and opens each cdc dataset's source through the connector registry (same
/// builtins + restored-package registry `run`/`plan` build). A connector that does not implement
/// <see cref="IChangeCaptureAdmin"/> is reported, never treated as an error: cdc admin is an optional
/// connector surface.
///
/// Sync-state is read and cleared through whichever backend <c>state:</c> resolved to
/// (<see cref="StateBackendFactory"/>), exactly as the run path does -- a hardcoded
/// <c>SyncStateStore.Local</c> here would make `pz cdc status` report empty state and, far worse, make
/// `pz cdc drop` clear a local file the next run never reads under <c>backend: sqlserver</c>: the
/// operator would expect a re-snapshot while the run resumed from the remote token.
/// Both verbs already do a full project load
/// (they need connections + the connector registry), so unlike `pz state`/`pz clean` there is no
/// no-project-load property to preserve and <see cref="StateBackendFactory.Create(PzProject, string, TimeProvider, string?)"/>
/// composes straight off the loaded project.</summary>
internal static class CdcCommand
{
    public static Command Create()
    {
        var cdc = new Command("cdc", "Inspect and tear down server-side change-capture (cdc) state");
        cdc.Subcommands.Add(CreateStatus());
        cdc.Subcommands.Add(CreateDrop());
        return cdc;
    }

    private static Command CreateStatus()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var command = new Command("status",
            "Report server-side change-capture state for every cdc dataset in the project. " +
            "Exit 0 when every reported dataset is healthy, 1 when any is unhealthy.");
        command.Options.Add(projectOption);
        command.Options.Add(SharedOptions.LogFormat);
        command.Options.Add(SharedOptions.StateUrl);
        command.SetAction((parseResult, ct) => Status(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(SharedOptions.LogFormat),
            parseResult.GetValue(SharedOptions.StateUrl),
            ct));
        return command;
    }

    private static Command CreateDrop()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var targetArgument = new Argument<string[]>("target")
        {
            Description = "The cdc dataset to drop, as <source>.<dataset> (exactly one required -- no bulk drop)",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var forceOption = new Option<bool>("--force")
        {
            Description = "Drop the replication slot even though this state store cannot show it is its own (no " +
                "position for the dataset, or a position from another slot or passed by another reader): it may " +
                "be another environment's, so use only for an orphan",
        };
        var command = new Command("drop",
            "Drop server-side change-capture state for ONE cdc dataset and clear pz's sync-state " +
            "entry for it (in whichever store `state:` resolved to), so the next run re-snapshots. " +
            "Refused, unless --force, when the slot exists and the store cannot show it is its own.");
        command.Options.Add(projectOption);
        command.Options.Add(forceOption);
        command.Options.Add(SharedOptions.LogFormat);
        command.Options.Add(SharedOptions.StateUrl);
        command.Options.Add(PolicyArgs.ApprovedPlan);
        command.Arguments.Add(targetArgument);
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Drop(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(targetArgument) ?? [],
            parseResult.GetValue(SharedOptions.LogFormat),
            parseResult.GetValue(SharedOptions.StateUrl),
            ct,
            parseResult.GetValue(forceOption))));
        return command;
    }

    // ---- status ----

    internal static async Task<int> Status(string projectDir, string? logFormatRaw, string? stateUrlRaw, CancellationToken ct)
    {
        if (!RunCommand.TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        var (loadExit, project, registry, host, backends) = await LoadAsync(projectDir, stateUrlRaw, ct);
        if (loadExit is { } exit)
        {
            return exit;
        }

        await using var connectorHost = host;

        var output = CdcOutput.For(logFormat, TimeProvider.System);
        var cdcDatasets = CdcDatasets(project).ToList();
        if (cdcDatasets.Count == 0)
        {
            output.NoCdcDatasets();

            return ExitCodes.Ok;
        }

        // Same provenance rule as a run: an ambient backend is printed,
        // the untouched default stays silent.
        if (project.State.BackendSource != "default")
        {
            output.Note($"note: state backend: {backends.Description}");
        }

        var syncState = backends.SyncState;
        var anyUnhealthy = false;

        output.StatusHeader();

        foreach (var group in cdcDatasets.GroupBy(d => d.Source.Name, StringComparer.Ordinal))
        {
            var source = group.First().Source;
            if (!registry.TryGetSource(source.Connector, out var connector))
            {
                foreach (var (_, dataset) in group)
                {
                    output.Status(Unsupported(source, dataset, StoredToken(syncState, source.Name, dataset.Name)));
                }

                continue;
            }

            var opened = await connector.OpenAsync(registry.ConfigFor(source), ct);
            try
            {
                foreach (var (_, dataset) in group)
                {
                    var key = $"{source.Name}.{dataset.Name}";
                    var storedToken = StoredToken(syncState, source.Name, dataset.Name);
                    if (opened is not IChangeCaptureAdmin admin)
                    {
                        output.Status(Unsupported(source, dataset, storedToken));
                        continue;
                    }

                    // Carry the stored token into the spec: it is what lets the connector tell "never
                    // started, the first run creates the slot" apart from "started, then lost its
                    // server-side state" -- opposite situations with opposite remediations.
                    var spec = SpecBuilder.ForSourceLoad(new SourceDatasetDef(source, dataset))
                        with { PriorSyncState = storedToken };
                    var status = await admin.GetChangeCaptureStatusAsync(spec, ct);
                    output.Status(new CdcStatusRow(key, source.Connector, AdminSupported: true, status.Healthy,
                        status.PositionName, storedToken, status.RetainedBytes, status.Detail));
                    anyUnhealthy |= !status.Healthy;
                }
            }
            finally
            {
                await opened.DisposeAsync();
            }
        }

        return anyUnhealthy ? ExitCodes.NodeFailures : ExitCodes.Ok;
    }

    /// <summary>The load phase both verbs share. `--state-url` is applied before the state backends are
    /// composed, so status reads and drop clears the store a platform's runs use, the same precedence
    /// `pz run` has (it outranks project.yml's state: and PZ_STATE_*).</summary>
    private static async Task<(int? Exit, PzProject Project, ConnectorRegistry Registry,
        Pz.PackageManagement.Hosting.ConnectorHosts? Host, StateBackends Backends)> LoadAsync(
        string projectDir, string? stateUrlRaw, CancellationToken ct)
    {
        try
        {
            var open = new PzHost().Open(projectDir, new OpenOptions(StateUrl: stateUrlRaw));
            if (open.Usage is { } usage)
            {
                Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: {usage}");
                return (ExitCodes.ConfigError, null!, null!, null, null!);
            }

            if (open.Value is not { } session)
            {
                SharedInputHelpers.WriteErrors(open.Errors);

                return (ExitCodes.ConfigError, null!, null!, null, null!);
            }

            var project = session.Project;
            var (registry, host) = await new PzHost().OpenRegistryAsync(
                project, projectDir, new RegistryOptions(OnMessage: SharedInputHelpers.PrintAdvisory), ct);
            var backends = StateBackendFactory.Create(project, projectDir, TimeProvider.System, ct: ct);
            return (null, project, registry, host, backends);
        }
        catch (PzValidationException ex)
        {
            SharedInputHelpers.WriteErrors(ex.Errors);

            return (ExitCodes.ConfigError, null!, null!, null, null!);
        }
        catch (PzConfigException ex)
        {
            SharedInputHelpers.WriteErrors([ex.Error]);
            return (ExitCodes.ConfigError, null!, null!, null, null!);
        }
    }

    private static string? StoredToken(SyncStateStore syncState, string source, string dataset) =>
        syncState.Get(SyncStateStore.Key(source, dataset))?.Token;

    private static CdcStatusRow Unsupported(ConnectionDef source, DatasetDef dataset, string? storedToken) =>
        new($"{source.Name}.{dataset.Name}", source.Connector, AdminSupported: false, Healthy: null,
            PositionName: null, storedToken, RetainedBytes: null, Detail: []);

    // ---- drop ----

    internal static async Task<int> Drop(string projectDir, string[] targets, string? logFormatRaw, string? stateUrlRaw,
        CancellationToken ct, bool force = false)
    {
        if (targets.Length != 1)
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.CdcTargetInvalid}: usage: pz cdc drop <source>.<dataset> (exactly one target, no bulk drop)");
            return ExitCodes.ConfigError;
        }

        // Split on the FIRST dot only: a connection name is a plain identifier, but an entity may itself be
        // dotted (sqlserver's schema.table), and `pz cdc status` reports it as <connection>.<schema>.<table>.
        var parts = targets[0].Split('.', 2);
        if (parts is not [{ Length: > 0 } sourceName, { Length: > 0 } datasetName])
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.CdcTargetInvalid}: usage: pz cdc drop <source>.<dataset> -- got '{targets[0]}'");
            return ExitCodes.ConfigError;
        }

        if (!RunCommand.TryParseLogFormat(logFormatRaw, out var logFormat))
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: invalid --log-format value '{logFormatRaw}' (expected 'text' or 'json')");
            return ExitCodes.ConfigError;
        }

        // Policy: dropping server-side capture state is a state change (approval `cdc_drop`), refused before the
        // project's connectors are opened.
        var policy = Pz.Host.Policy.StatePolicy.Evaluate(
            projectDir, PolicyArgs.EnvValue, PolicyArgs.ActorValue, "cdc_drop", targets[0], PolicyArgs.ApprovedPlanValue);
        if (policy.Errors.Count > 0)
        {
            SharedInputHelpers.WriteErrors(policy.Errors);
            return ExitCodes.ConfigError;
        }

        var (loadExit, project, registry, host, backends) = await LoadAsync(projectDir, stateUrlRaw, ct);
        if (loadExit is { } exit)
        {
            return exit;
        }

        await using var connectorHost = host;

        var source = project.Connections.FirstOrDefault(s => string.Equals(s.Name, sourceName, StringComparison.Ordinal));
        var dataset = source?.Datasets.FirstOrDefault(d => string.Equals(d.Name, datasetName, StringComparison.Ordinal));
        if (source is null || dataset is null || dataset.SyncMode?.Mode != SyncMode.Cdc)
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.CdcTargetNotFound}: '{targets[0]}' is not a cdc dataset in this project " +
                "(declare `sync: { mode: cdc }` on it, or check `pz cdc status` for the list)");
            return ExitCodes.ConfigError;
        }

        if (!registry.TryGetSource(source.Connector, out var connector))
        {
            Console.Error.WriteLine(
                $"error {PzErrorCode.CdcTargetNotFound}: source '{sourceName}' connector '{source.Connector}' " +
                "is not registered (admin unsupported)");
            return ExitCodes.ConfigError;
        }

        var key = SyncStateStore.Key(sourceName, datasetName);
        var isSqlServer = string.Equals(source.Connector, "sqlserver", StringComparison.Ordinal);
        var spec = SpecBuilder.ForSourceLoad(new SourceDatasetDef(source, dataset));
        var opened = await connector.OpenAsync(registry.ConfigFor(source), ct);
        string? positionName;
        try
        {
            if (opened is not IChangeCaptureAdmin admin)
            {
                Console.Error.WriteLine(
                    $"error {PzErrorCode.CdcTargetNotFound}: connector '{source.Connector}' " +
                    "does not support cdc admin operations (admin unsupported)");
                return ExitCodes.ConfigError;
            }

            // Status is read BEFORE the drop, while the admin connection is still open, so the summary
            // below can print the exact slot/capture-instance name through the public ABI record
            // (ChangeCaptureStatus.PositionName) instead of reaching into connector internals.
            // The stored token rides along, so the connector can tell whether the slot is evidently not its own.
            var storedToken = backends.SyncState.Get(key)?.Token;
            var status = await admin.GetChangeCaptureStatusAsync(spec with { PriorSyncState = storedToken }, ct);
            positionName = status.PositionName;

            // A slot this store cannot show is its own (it holds no position for the dataset, or its position was
            // read from another slot or passed by another reader) may be another environment's or state store's,
            // and dropping it loses every change its reader has not read yet. Nothing to refuse when the slot does
            // not exist (the drop is a no-op), nor for SQL Server, whose drop changes nothing server-side.
            var notOwned = storedToken is null
                ? $"this state store has no position for '{key}'"
                : status.OwnershipConflict;
            if (!force && !isSqlServer && status.Exists != false && notOwned is not null)
            {
                Console.Error.WriteLine(
                    $"error {PzErrorCode.CdcDropWithoutPosition}: {notOwned}, so replication slot '{positionName}' " +
                    "may not be its own. Another environment or state store is probably reading it, and dropping it " +
                    "would lose its changes. Give this one its own slot with `sync.slot`, or, if " +
                    $"'{positionName}' is an orphan, drop it (`pz cdc drop --force {key}`, or " +
                    $"`select pg_drop_replication_slot('{positionName}')`)");
                return ExitCodes.ConfigError;
            }

            await admin.DropChangeCaptureStateAsync(spec, ct);
        }
        finally
        {
            await opened.DisposeAsync();
        }

        // The seam this verb exists for: the entry must vanish from the SAME store the next run reads
        // (backends.SyncState), or the drop is a silent no-op under a remote backend.
        var output = CdcOutput.For(logFormat, TimeProvider.System);
        if (project.State.BackendSource != "default")
        {
            output.Note($"note: state backend: {backends.Description}");
        }

        backends.SyncState.Remove(key);

        // SQL Server's admin drop is a deliberate no-op (server-side cdc disablement is the DBA's call),
        // so the summary carries the exact `sp_cdc_disable_table` statement instead of pretending anything
        // server-side changed. Schema/table come from the dataset's own entity NAME, split here rather
        // than through a connector-internal helper the CLI cannot reference.
        var remediation = new List<string>();
        if (isSqlServer)
        {
            var dot = datasetName.LastIndexOf('.');
            var schema = dot < 0 ? "dbo" : datasetName[..dot];
            var table = dot < 0 ? datasetName : datasetName[(dot + 1)..];
            remediation.Add(
                $"EXEC sys.sp_cdc_disable_table @source_schema = N'{schema}', @source_name = N'{table}', " +
                $"@capture_instance = N'{positionName}';");
        }

        output.Dropped(new CdcDropSummary($"{sourceName}.{datasetName}", source.Connector, positionName,
            ServerSideDropped: !isSqlServer, remediation, project.State.IsLocal));
        return ExitCodes.Ok;
    }

    private static IEnumerable<(ConnectionDef Source, DatasetDef Dataset)> CdcDatasets(PzProject project) =>
        from source in project.Connections
        from dataset in source.Datasets
        where dataset.SyncMode?.Mode == SyncMode.Cdc
        select (source, dataset);
}
