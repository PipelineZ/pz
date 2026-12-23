using Pz.Engine.Execution;
using System.Collections;
using Pz.Contracts;
using Pz.Core.Artifacts;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.Diagnostics.Otel;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Planning;
using Pz.Engine.Validation;
using Pz.Host.Policy;
using Pz.PackageManagement.Hosting;

namespace Pz.Host;

/// <summary>How <see cref="PzHost.Open"/> loads. <see cref="VarOverrides"/> are already parsed (the CLI and
/// the MCP server word a bad <c>vars</c> differently, so each parses its own). <see cref="RewriteLoadError"/>
/// lets a front end rephrase a load error's hint for its audience. <see cref="OnMessage"/> receives every
/// message the session produces, at the moment it is produced. <see cref="StateUrl"/> is an explicit
/// <c>--state-url</c>: it outranks project.yml's <c>state:</c> block and every inherited <c>PZ_STATE_*</c>
/// variable (a malformed one is <see cref="HostResult{T}.Usage"/>). <see cref="RecordPhases"/> makes the session
/// time its own load and compile, for the run that adopts them (`pz run`); without it a run's load and compile
/// are not timed. <see cref="Environment"/> and <see cref="Actor"/> choose the rules of policy.yml that apply (see
/// <see cref="PolicyScopes"/>); a malformed policy.yml is an error of Open, never a silent allow-all.
/// <see cref="Overlay"/> lays an editor's unsaved buffers over the project (see <see cref="ProjectOverlay"/>): the
/// session is then an overlay session, which compiles, validates (without <c>Connect</c>) and plans, but refuses to
/// run, retry or write anything (PZ0619). A session opened inside <see cref="ProjectOverlay.Enter"/> is one too.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record OpenOptions(
    IReadOnlyDictionary<string, object?>? VarOverrides = null,
    Func<PzError, PzError>? RewriteLoadError = null,
    Action<HostMessage>? OnMessage = null,
    string? StateUrl = null,
    bool RecordPhases = false,
    string? Environment = null,
    Pz.Core.Policy.PolicyActor? Actor = null,
    ProjectOverlay? Overlay = null);

/// <summary><see cref="Anchor"/> applies the project-directory anchor before compiling (what `pz plan` does):
/// every node carries its connection's config, so a caller that opens connectors from the DAG needs the anchor
/// in the DAG, not only in the project.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record CompileOptions(bool Anchor = false);

/// <summary>A compiled project. <see cref="Project"/> is anchored exactly when
/// <see cref="CompileOptions.Anchor"/> was set.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record CompiledProject(PzProject Project, CompiledDag Dag);

/// <summary>Tiers 3-5 of `pz validate`: <see cref="Connect"/> adds tier 5 (live connectivity and schema
/// drift); <see cref="WriteSchemaCache"/> persists what tier 5 fetched to <c>.pz/target/schemas.json</c>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ValidateOptions(bool Connect, bool NoLockCheck = false, bool WriteSchemaCache = false);

[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ValidationReport(
    int Pipelines, int ConnectionsChecked, IReadOnlyList<string> UndeclaredDatasets);

/// <summary>`pz plan`'s input. <see cref="Names"/>, <see cref="Select"/> and <see cref="All"/> choose the
/// effective set exactly as `pz run` would (see <see cref="RunSelection"/>), without gating a bare
/// multi-flow project.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PlanOptions(
    string[]? Names = null, string? Select = null, bool All = false, bool NoLockCheck = false, bool FullRefresh = false);

/// <summary><see cref="Plan"/> always covers the full project; <see cref="Rows"/> is the part a selection
/// narrows it to, and <see cref="FilteredBySelection"/> says whether one did. <see cref="Project"/> is the
/// anchored project the plan was made over.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record PlanReport(
    PzProject Project, CompiledDag FullDag, ExecutionPlan Plan, IReadOnlyList<PlannedNode> Rows,
    bool FilteredBySelection)
{
    /// <summary>What the effective selection would do to the world (see <see cref="EffectCalculator"/>), derived from the
    /// compiled DAG; nothing executed.</summary>
    public IReadOnlyList<Pz.Contracts.ChangeEffectItem> Effects { get; init; } = [];

    /// <summary><c>sha256:</c> of <see cref="Effects"/> (see <see cref="Pz.Contracts.EffectsHasher"/>): what an approval
    /// of this plan names.</summary>
    public string EffectsHash { get; init; } = string.Empty;

    /// <summary>What policy.yml says about running this plan as the session's actor; empty when it allows, or when there
    /// is no policy.</summary>
    public IReadOnlyList<PolicyDecision> PolicyDecisions { get; init; } = [];
}

/// <summary>One loaded project and everything derived from it. Holds no unmanaged resource: the run lock, the
/// staging database and the connector hosts live exactly as long as a <see cref="RunAsync"/> call, so
/// <see cref="DisposeAsync"/> is a no-op, there so callers already <c>await using</c> a session.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed class ProjectSession : IAsyncDisposable
{
    private readonly PzHost _host;
    private readonly IReadOnlyDictionary<string, string> _env;

    /// <summary>The values a run's failure diagnostics mask (<see cref="RunSecretSet"/>).</summary>
    internal RunSecrets? Secrets(PzProject project, Pz.Core.Dag.CompiledDag dag) => RunSecretSet.Build(_env, project, dag);
    private readonly Action<HostMessage>? _onMessage;
    private readonly Dictionary<bool, (CompiledProject Compiled, IReadOnlyList<HostMessage> Messages)> _compiled = [];

    internal ProjectSession(
        PzHost host, PzProject project, string projectDir, IReadOnlyDictionary<string, string> env,
        Action<HostMessage>? onMessage, RunPhaseClock? phases = null)
    {
        _host = host;
        Project = project;
        ProjectDir = projectDir;
        _env = env;
        _onMessage = onMessage;
        Phases = phases;
    }

    internal PzHost Host => _host;

    /// <summary>The environment, actor and rules policy.yml selected for this session
    /// (<see cref="PolicyScope.None"/> when the project has no policy).</summary>
    public PolicyScope Policy { get; internal init; } = PolicyScope.None;

    /// <summary>True when the project was read with an editor's buffers laid over it: the session refuses to run,
    /// retry, validate with <c>Connect</c> or write a target file (PZ0619).</summary>
    public bool IsOverlay { get; internal init; }

    private PzError OverlayRefusal(string what) => new(PzErrorCode.OverlayRefused,
        $"{what} needs the project as saved: this session reads unsaved editor buffers.", null, null,
        "save the files, then open the project without an overlay");

    internal Action<HostMessage>? OnMessage => _onMessage;

    /// <summary>The clock that timed this session's load and compile, when it was opened with
    /// <see cref="OpenOptions.RecordPhases"/>; a run adopts it.</summary>
    internal RunPhaseClock? Phases { get; }

    /// <summary>The project as loaded, NOT anchored.</summary>
    public PzProject Project { get; }

    public string ProjectDir { get; }

    /// <summary>The host's clock, for the plan gate's approval expiry.</summary>
    internal TimeProvider Time => _host.Time;

    /// <summary>Snapshots every environment variable visible to this process into a string-to-string map: a
    /// plain foreach, last value wins per key (not a LINQ <c>ToDictionary</c>, which throws on the duplicate
    /// keys a Windows environment can yield).</summary>
    public static Dictionary<string, string> SnapshotEnvironment()
    {
        var env = new Dictionary<string, string>();
        foreach (DictionaryEntry entry in Environment.GetEnvironmentVariables())
        {
            if (entry.Key is string key)
            {
                env[key] = entry.Value?.ToString() ?? string.Empty;
            }
        }

        return env;
    }

    /// <summary>The project-directory anchor every verb applies before compiling, with the package-manifest
    /// half looked up from the project's own <c>.pz/packages</c> (see <see cref="ProjectDirectoryAnchor"/>).</summary>
    public static PzProject AnchorTo(PzProject project, string projectDir) =>
        ProjectDirectoryAnchor.Inject(
            project, projectDir,
            PackageManifests.AnchoredConnectorNames(Path.Combine(projectDir, ".pz", "packages")));

    /// <summary><paramref name="project"/> anchored to this session's project directory.</summary>
    public PzProject Anchored(PzProject project) => AnchorTo(project, ProjectDir);

    /// <summary>Renders the pipelines and builds the DAG; memoized per <see cref="CompileOptions.Anchor"/>.
    /// The compile messages (warnings, then notices) are delivered to <see cref="OpenOptions.OnMessage"/>
    /// once, by the call that compiles.</summary>
    public HostResult<CompiledProject> Compile(CompileOptions? options = null)
    {
        var (compiled, messages, errors, fatal) = CompileCore(options?.Anchor ?? false);
        return new HostResult<CompiledProject>(compiled, DiagnosticMapper.From(errors), messages, fatal);
    }

    private (CompiledProject? Compiled, IReadOnlyList<HostMessage> Messages, IReadOnlyList<PzError> Errors, bool Fatal)
        CompileCore(bool anchor)
    {
        if (_compiled.TryGetValue(anchor, out var memo))
        {
            return (memo.Compiled, memo.Messages, [], false);
        }

        try
        {
            PzProject project;
            CompiledDag dag;
            var notices = new List<string>();
            using (Phases?.Begin(RunPhaseClock.Compile))
            {
                project = anchor ? Anchored(Project) : Project;
                var renderCtx = new RenderContext(project, Guid.NewGuid().ToString("N"), _host.Time.GetUtcNow())
                {
                    Env = _env,
                    Untrusted = IsOverlay,
                };
                using var sqlAst = new DuckDbSqlAstReader();
                dag = DagCompiler.Compile(project, renderCtx, notices, sqlAst);
            }

            if (project.Pipelines.Count == 0)
            {
                // An empty project compiles and runs to "0 succeeded"; say what it is missing.
                notices.Add(NoPipelinesNotice);
            }

            if (ProtectedPaths.FindInsideProjectState(dag, ProjectDir) is { Count: > 0 } inside)
            {
                return (null, [], inside, false);
            }

            var messages = new List<HostMessage>();
            DeliverWarnings(messages, dag.Warnings);
            foreach (var notice in notices)
            {
                Deliver(messages, new HostMessage(HostMessageKind.Notice, notice));
            }

            var compiled = new CompiledProject(project, dag);
            _compiled[anchor] = (compiled, messages);
            return (compiled, messages, [], false);
        }
        catch (PzValidationException ex)
        {
            return (null, [], ex.Errors, ex.IsFatal);
        }
    }

    /// <summary>The compile notice of a project with no pipeline files.</summary>
    internal const string NoPipelinesNotice = "no pipelines yet: create pipelines/<name>.sql";

    private void Deliver(List<HostMessage> messages, HostMessage message)
    {
        messages.Add(message);
        _onMessage?.Invoke(message);
    }

    private void DeliverWarnings(List<HostMessage> messages, IReadOnlyList<PzWarning> warnings)
    {
        foreach (var warning in warnings)
        {
            Deliver(messages, new HostMessage(HostMessageKind.Warning, warning.Message, warning));
        }
    }

    /// <summary>Tiers 2-5 of `pz validate` (tier 1 was <see cref="PzHost.Open"/>): compile, connector
    /// registry, connector config schemas, SQL dry-compile, and with <see cref="ValidateOptions.Connect"/> live
    /// connectivity. Cheapest first: a broken project never reaches a network probe. Every tier reports all
    /// its findings before the next tier runs. Tiers 3 and 4 validate the project as the user wrote it; the
    /// anchor applies only to the instance tier 5 opens connectors with.</summary>
    public async Task<HostResult<ValidationReport>> ValidateAsync(ValidateOptions options, CancellationToken ct)
    {
        var messages = new List<HostMessage>();
        if (IsOverlay && (options.Connect || options.WriteSchemaCache))
        {
            // Connecting reads credentials and opens the connections the buffers name, with no commit behind them.
            return Failed<ValidationReport>([OverlayRefusal("validating with --connect")], messages);
        }

        try
        {
            var (compiled, compileMessages, errors, fatal) = CompileCore(anchor: false);
            messages.AddRange(compileMessages);
            if (compiled is null)
            {
                return Failed<ValidationReport>(errors, messages, fatal);
            }

            var dag = compiled.Dag;
            // Tiers 3-5 validate the EFFECTIVE connections, not the loaded ones: an entity may be declared
            // entirely at its source()/sink() call site, and a validator reading the loaded project would skip
            // it -- silently, which is exactly how drift detection would be lost on a call-site contract.
            var project = compiled.Project with { Connections = dag.Connections };

            // Unsaved buffers never reach connector code: under an overlay no connector is opened, so tier 3 (the
            // connectors' own config checks) is skipped and only the saved project gets it.
            await using var lease = IsOverlay ? null : await _host.OpenRegistryAsync(
                project, ProjectDir,
                new RegistryOptions(NoLockCheck: options.NoLockCheck, OnMessage: m => Deliver(messages, m)), ct)
                .ConfigureAwait(false);

            // Tier 3: connector connection/dataset config schemas + cross-field ValidateAsync, as the user
            // wrote them (pre-base_dir-injection).
            if (lease is not null)
            {
                var tier3Warnings = new List<PzWarning>();
                var tier3Errors = await ConnectorConfigValidator.ValidateAsync(
                    project, lease.Registry, ct, tier3Warnings, Anchored(project)).ConfigureAwait(false);
                DeliverWarnings(messages, tier3Warnings);
                if (tier3Errors.Count > 0)
                {
                    return Failed<ValidationReport>(tier3Errors, messages);
                }
            }
            else
            {
                Deliver(messages, new HostMessage(HostMessageKind.Notice, OverlayConnectorNotice));
            }

            // Tier 4: SQL dry-compile against contract-derived empty tables (throwaway DuckDB session).
            var dry = await SqlDryCompiler.RunAsync(dag, project.Extensions, ct, lockDown: IsOverlay).ConfigureAwait(false);
            if (dry.Errors.Count > 0)
            {
                return Failed<ValidationReport>(dry.Errors, messages);
            }

            DeliverWarnings(messages, dry.Warnings);
            foreach (var dataset in dry.UndeclaredDatasets)
            {
                var affected = CountSkippedDependents(dag, dataset, dry.SkippedPipelines);
                Deliver(messages, new HostMessage(
                    HostMessageKind.Notice,
                    $"dataset '{dataset}' has no columns: contract — {affected} pipeline(s) not dry-compiled"));
            }

            if (options.Connect)
            {
                var connectivity = await ConnectivityValidator.RunAsync(Anchored(project), lease!.Registry, ct)
                    .ConfigureAwait(false);
                if (options.WriteSchemaCache)
                {
                    SchemaCacheWriter.Write(connectivity.FetchedSchemas, TargetDir);
                }

                foreach (var note in connectivity.Notes)
                {
                    Deliver(messages, new HostMessage(HostMessageKind.Notice, note));
                }

                if (connectivity.Errors.Count > 0)
                {
                    return Failed<ValidationReport>(connectivity.Errors, messages);
                }
            }

            // One count per CONNECTION, not per direction: a connector that reads and writes (postgres,
            // localfiles) would otherwise report every connection twice.
            var connectionsChecked = lease is not { Registry: var registry } ? 0 : project.Connections.Count(
                c => registry.TryGetSource(c.Connector, out _) || registry.TryGetSink(c.Connector, out _));
            return new HostResult<ValidationReport>(
                new ValidationReport(project.Pipelines.Count, connectionsChecked, dry.UndeclaredDatasets), [], messages);
        }
        catch (PzValidationException ex)
        {
            return Failed<ValidationReport>(ex.Errors, messages, ex.IsFatal);
        }
    }

    /// <summary>What `pz plan` shows: the per-node edge strategy the engine would use, planned over the
    /// anchored project and the same effective set `pz run` with this selection would execute. Writes
    /// nothing; <see cref="WritePlan"/> persists it.</summary>
    /// <summary>The notice an overlay validation gives in place of the connectors' own config checks.</summary>
    public const string OverlayConnectorNotice =
        "connector settings are checked on save: unsaved editor text is never handed to a connector";

    public async Task<HostResult<PlanReport>> PlanAsync(PlanOptions options, CancellationToken ct)
    {
        var messages = new List<HostMessage>();
        // Planning opens every connector with its connection settings: buffers never reach connector code.
        if (IsOverlay)
        {
            return Failed<PlanReport>([OverlayPosture.Refused("planning")], messages);
        }

        try
        {
            var (compiled, compileMessages, errors, fatal) = CompileCore(anchor: true);
            messages.AddRange(compileMessages);
            if (compiled is null)
            {
                return Failed<PlanReport>(errors, messages, fatal);
            }

            var project = compiled.Project;
            var fullDag = compiled.Dag;
            var runDag = new CompiledDag([.. fullDag.Nodes.Where(n => n.Kind != NodeKind.Check)]);

            // Resolved before planning: the planner takes the same effective set `pz run` with this selection
            // would execute, so a refusal on a node outside it is recorded, not raised -- `pz plan <flow>`
            // shows exactly the plan `pz run <flow>` will use.
            var selection = RunSelection.Resolve(
                fullDag, options.Names ?? [], options.Select, options.All, gateBareMultiFlow: false);

            await using var lease = await _host.OpenRegistryAsync(
                project, ProjectDir,
                new RegistryOptions(NoLockCheck: options.NoLockCheck, OnMessage: m => Deliver(messages, m)), ct)
                .ConfigureAwait(false);
            var plan = await new ExecutionPlanner(lease.Registry)
                .PlanAsync(runDag, project.Engine.ForceUniversal, ct, project.Engine,
                    RunOrchestrator.EffectiveNodeIds(runDag, selection))
                .ConfigureAwait(false);
            var rows = selection is null ? plan.Nodes : [.. plan.Nodes.Where(n => selection.Contains(n.Id))];
            var effective = RunOrchestrator.EffectiveNodeIds(runDag, selection);
            IReadOnlyList<DagNode> effectiveNodes = [.. runDag.Nodes.Where(n => effective is null || effective.Contains(n.Id))];
            var effects = EffectCalculator.Items(effectiveNodes, options.FullRefresh);
            return new HostResult<PlanReport>(
                new PlanReport(project, fullDag, plan, rows, selection is not null)
                {
                    Effects = effects,
                    EffectsHash = EffectsHasher.Hash(effects),
                    PolicyDecisions = EffectCalculator.Decide(Policy, PolicyOperation.Run, effectiveNodes, effects),
                },
                [], messages);
        }
        catch (PzValidationException ex)
        {
            return Failed<PlanReport>(ex.Errors, messages, ex.IsFatal);
        }
    }

    /// <summary>Executes the project: the implicit pre-run dry-compile, the selection, then the run itself, whose
    /// finalisation order is load-bearing (the terminal run-results snapshot is the last durable action, after
    /// retention, the renderer drain, watermark and sync-state advancement). Compiles anchored when the caller has
    /// not. What the run says besides errors arrives in <see cref="HostResult{T}.Messages"/> and, as it is raised,
    /// at <see cref="OpenOptions.OnMessage"/>. <paramref name="observer"/> receives the run's events.
    /// Cancellation is the caller's to report: it escapes as <see cref="OperationCanceledException"/>.</summary>
    public async Task<HostResult<RunOutcome>> RunAsync(RunRequest request, RunObserver? observer, CancellationToken ct)
    {
        if (IsOverlay)
        {
            return new HostResult<RunOutcome>(new RunOutcome(null, RunExit.Refused, null, []),
                DiagnosticMapper.From([OverlayRefusal("a run")]), []);
        }

        var compile = Compile(new CompileOptions(Anchor: true));
        if (compile.Value is not { } compiled)
        {
            return new HostResult<RunOutcome>(
                new RunOutcome(null, RunExit.Refused, null, []), compile.Errors, [], compile.IsFatal);
        }

        return await RunExecutor.ExecuteAsync(this, compiled, request, observer, ct).ConfigureAwait(false);
    }

    /// <summary>What `pz retry` would run: compiles anchored when the caller has not, dry-compiles (validation tier
    /// 4, before any prior-run state is read), then reads the newest run that is not a `pz test` and plans which of
    /// its failed and skipped nodes to run again, what staged data to reuse and which committed sink writes to carry
    /// forward. A prior run that cannot be retried at all (none, interrupted, fatal), a broken pipeline and a state
    /// backend that cannot be reached are <see cref="HostResult{T}.Errors"/>; "nothing to retry" is a result, not an
    /// error. Pass <see cref="RetryPlanResult.Plan"/> to <see cref="RunAsync"/> through
    /// <see cref="RunRequest.Retry"/>.</summary>
    public async Task<HostResult<RetryPlanResult>> PlanRetryAsync(RetryOptions options, CancellationToken ct)
    {
        if (IsOverlay)
        {
            return Failed<RetryPlanResult>([OverlayRefusal("a retry")], []);
        }

        var compile = Compile(new CompileOptions(Anchor: true));
        if (compile.Value is not { } compiled)
        {
            return Failed<RetryPlanResult>(compile.Errors, [], compile.IsFatal);
        }

        try
        {
            var dry = await SqlDryCompiler.RunAsync(compiled.Dag, compiled.Project.Extensions, ct).ConfigureAwait(false);
            if (dry.Errors.Count > 0)
            {
                return Failed<RetryPlanResult>(dry.Errors, []);
            }

            var (result, refusal) = RetryPlanner.Build(
                _host, compiled.Project, compiled.Dag, ProjectDir, options.FullRefresh, options.RunId);
            return refusal is not null
                ? Failed<RetryPlanResult>([refusal], [])
                : new HostResult<RetryPlanResult>(result, [], []);
        }
        catch (PzConfigException ex)
        {
            // The state backend's own failures (PZ0125 credentials, PZ0518 unreachable, PZ0519 schema) are config
            // errors with a code and a next step, not "unexpected engine failure". Already secret-hygienic:
            // SqlStateConnection.Unavailable never includes the connection string.
            return Failed<RetryPlanResult>([ex.Error], []);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && ct.IsCancellationRequested))
        {
            return Failed<RetryPlanResult>([EngineFailureMapper.Map(ex)], [], fatal: true);
        }
    }

    /// <summary>Writes <c>.pz/target/manifest.json</c> for <paramref name="nodes"/> of <paramref name="compiled"/>.</summary>
    /// <exception cref="InvalidOperationException">On an overlay session (<see cref="IsOverlay"/>), which writes
    /// nothing.</exception>
    public void WriteManifest(CompiledProject compiled, IReadOnlyList<DagNode> nodes)
    {
        RefuseWriteOnOverlay();
        ManifestWriter.Write(compiled.Dag, nodes, compiled.Project, TargetDir);
    }

    /// <summary>Writes <c>.pz/target/plan.json</c>: always the full-project plan.</summary>
    /// <exception cref="InvalidOperationException">On an overlay session (<see cref="IsOverlay"/>), which writes
    /// nothing.</exception>
    public void WritePlan(PlanReport report)
    {
        RefuseWriteOnOverlay();
        PlanWriter.Write(report.Plan, TargetDir, EffectCalculator.Items(report.FullDag.Nodes.Where(n => n.Kind != NodeKind.Check)));
    }

    private void RefuseWriteOnOverlay()
    {
        if (IsOverlay)
        {
            throw new InvalidOperationException("an overlay session writes nothing to .pz/target");
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private string TargetDir => Path.Combine(ProjectDir, ".pz", "target");

    private static HostResult<T> Failed<T>(
        IReadOnlyList<PzError> errors, IReadOnlyList<HostMessage> messages, bool fatal = false) =>
        new(default, DiagnosticMapper.From(errors), messages, fatal);

    private static HostResult<T> Failed<T>(
        IReadOnlyList<Diagnostic> errors, IReadOnlyList<HostMessage> messages, bool fatal = false) =>
        new(default, errors, messages, fatal);

    /// <summary>Approximates how many pipelines a given undeclared "source.dataset" notice covers: every
    /// pipeline reachable downstream (direct or transitive) from that source's SourceLoad node that ended up
    /// in <paramref name="skippedPipelines"/>. A dry-compile result carries no per-dataset attribution, so a
    /// pipeline depending on more than one undeclared dataset is counted once per such notice, which is fine
    /// for an informational count.</summary>
    private static int CountSkippedDependents(CompiledDag dag, string datasetKey, IReadOnlyList<string> skippedPipelines)
    {
        var dotIndex = datasetKey.IndexOf('.');
        if (dotIndex < 0)
        {
            return 0;
        }

        var sourceName = datasetKey[..dotIndex];
        var datasetName = datasetKey[(dotIndex + 1)..];
        var sourceNodeName = $"src_{sourceName}__{datasetName}";
        var sourceNode = dag.Nodes.FirstOrDefault(n => n.Kind == NodeKind.SourceLoad && n.Name == sourceNodeName);
        if (sourceNode is null)
        {
            return 0;
        }

        var skippedSet = skippedPipelines.ToHashSet();
        return dag.Descendants(sourceNode.Id).Count(n => n.Kind == NodeKind.Pipeline && skippedSet.Contains(n.Name));
    }
}
