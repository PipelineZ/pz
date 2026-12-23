using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.DuckDb;
using Pz.Engine.Validation;

namespace Pz.Host;

/// <summary>How <see cref="PzHost.Analyze"/> treats an environment variable the project asks for.
/// <see cref="Strict"/> is what every verb does: an unset name is a load error (PZ0103). <see cref="Permissive"/>
/// resolves every name to a placeholder instead, so a project whose variables are supplied elsewhere (by a
/// platform, or on the machine that runs it) still analyses; the names asked for are reported in
/// <see cref="Manifest.ReferencedVariables"/>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum EnvPolicy
{
    Strict,
    Permissive,
}

/// <summary><paramref name="Environment"/> null means this process's environment (ignored under
/// <see cref="EnvPolicy.Permissive"/>, which reads none of it). <paramref name="RunId"/> and
/// <paramref name="RenderTime"/> are what templates see as the run's identity and start time; the defaults are fixed
/// so an analysis, and every node id derived from it, is the same every time. <paramref name="BindSchemas"/> asks
/// <see cref="PzHost.AnalyzeAsync"/> for each node's output columns (a DuckDB spin-up, and project.yml's
/// <c>extensions:</c> are loaded); <see cref="PzHost.Analyze"/> ignores it. <paramref name="PartialOnCompileError"/>
/// makes a project that loads but does not compile return a partial manifest next to its errors instead of none.
/// <paramref name="Overlay"/> lays an editor's unsaved buffers over the project on disk for this analysis only (see
/// <see cref="ProjectOverlay"/>); nothing is written. <paramref name="VarOverrides"/> are <c>--vars</c>.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record AnalyzeOptions(
    IReadOnlyDictionary<string, string>? Environment = null,
    EnvPolicy Env = EnvPolicy.Strict,
    string RunId = "analysis",
    DateTimeOffset? RenderTime = null,
    bool BindSchemas = false,
    bool PartialOnCompileError = false,
    ProjectOverlay? Overlay = null,
    IReadOnlyDictionary<string, object?>? VarOverrides = null);

/// <summary>The environment of a <see cref="EnvPolicy.Permissive"/> analysis: every name resolves to
/// <c>pzvar_&lt;NAME&gt;</c> and is recorded, so no real value ever enters the analysis. Names pz itself reads
/// (<c>PZ_*</c>) stay unset: a placeholder would be an invalid setting.</summary>
[SuppressMessage("Naming", "CA1710:Identifiers should have correct suffix",
    Justification = "An environment read through the dictionary interface pz accepts, not a collection to enumerate.")]
internal sealed class PermissiveEnvironment : IReadOnlyDictionary<string, string>
{
    private readonly ConcurrentDictionary<string, byte> _requested = new(StringComparer.Ordinal);

    public static string Placeholder(string name) => $"pzvar_{name}";

    public IReadOnlyList<string> Requested => [.. _requested.Keys.Order(StringComparer.Ordinal)];

    public bool TryGetValue(string key, [MaybeNullWhen(false)] out string value)
    {
        if (key.StartsWith("PZ_", StringComparison.OrdinalIgnoreCase))
        {
            value = null;
            return false;
        }

        _requested.TryAdd(key, 0);
        value = Placeholder(key);
        return true;
    }

    public string this[string key] => TryGetValue(key, out var v) ? v : throw new KeyNotFoundException(key);
    public bool ContainsKey(string key) => TryGetValue(key, out _);
    public IEnumerable<string> Keys => [];
    public IEnumerable<string> Values => [];
    public int Count => 0;
    public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => Enumerable.Empty<KeyValuePair<string, string>>().GetEnumerator();
    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

public sealed partial class PzHost
{
    /// <summary>Loads and compiles a project into its <see cref="Manifest"/> without running or connecting
    /// to anything: no staging database, no run lock, no connector I/O, no restore (the registry consulted for
    /// option schemas is the builtin one; an external connector's connections list only location keys). Never
    /// throws for a project that does not load or compile: the findings come back as
    /// <see cref="HostResult{T}.Errors"/>, and an analysis that cannot run at all (the SQL parser cannot start)
    /// as a PZ0500 error that says so. Warnings and compile notices arrive as <see cref="HostResult{T}.Messages"/>
    /// and, for the notices, in <see cref="Manifest.Notices"/>. An error while loading or compiling leaves
    /// <see cref="HostResult{T}.Value"/> null, unless <see cref="AnalyzeOptions.PartialOnCompileError"/> is set:
    /// then a compile error (the project loaded) returns a partial manifest next to the errors
    /// (<c>Value != null</c> and <c>Errors.Count &gt; 0</c>): connections, entities, connectors, lock file, CDC
    /// datasets, notices and referenced variables, with no nodes. Never binds output schemas;
    /// <see cref="AnalyzeAsync"/> does.</summary>
    public HostResult<Manifest> Analyze(string projectDir, AnalyzeOptions? options = null)
    {
        var stage = AnalyzeCompile(projectDir, options ?? new AnalyzeOptions());
        return stage.Failed ?? new HostResult<Manifest>(
            ManifestBuilder.Build(stage.Loaded!, stage.Anchored!, stage.Dag!, stage.Notices, stage.Referenced, projectDir),
            [], stage.Messages);
    }

    /// <summary>The rendered SQL of every pipeline node of a project, keyed by node name, for a tool that shows a
    /// node's compiled text (an editor hover). Compiled as <see cref="Analyze"/> does, under
    /// <see cref="EnvPolicy.Permissive"/>: an environment variable the SQL reads renders as a placeholder, never as
    /// its value. A project that does not load or compile returns its errors and no value.</summary>
    public HostResult<IReadOnlyDictionary<string, string>> PipelineSql(string projectDir) => PipelineSql(projectDir, null);

    /// <summary>As <see cref="PipelineSql(string)"/>, with an editor's unsaved buffers laid over the project.</summary>
    public HostResult<IReadOnlyDictionary<string, string>> PipelineSql(string projectDir, ProjectOverlay? overlay)
    {
        var stage = AnalyzeCompile(projectDir, new AnalyzeOptions(Env: EnvPolicy.Permissive, Overlay: overlay));
        if (stage.Failed is not null)
        {
            return new HostResult<IReadOnlyDictionary<string, string>>(null, stage.Failed.Errors, [], stage.Failed.IsFatal);
        }

        IReadOnlyDictionary<string, string> sql = stage.Dag!.Nodes
            .Where(n => n.Kind == NodeKind.Pipeline && n.RenderedSql is not null)
            .ToDictionary(n => n.Name, n => n.RenderedSql!, StringComparer.Ordinal);
        return new HostResult<IReadOnlyDictionary<string, string>>(sql, [], stage.Messages);
    }

    /// <summary>As <see cref="Analyze"/>, and when <see cref="AnalyzeOptions.BindSchemas"/> is set also runs the
    /// dry compile (an in-memory DuckDB session: no files, connectors or network, but project.yml's
    /// <c>extensions:</c> are loaded) and fills <see cref="ManifestNode.OutputSchema"/> on source-load and
    /// pipeline nodes. A pipeline that cannot bind (an upstream has no <c>columns:</c> contract, or a failed
    /// pipeline) gets no schema and a notice; its SQL errors (PZ0401) and extension-load errors are
    /// <see cref="HostResult{T}.Errors"/> next to the otherwise complete manifest. Without
    /// <see cref="AnalyzeOptions.BindSchemas"/> this is <see cref="Analyze"/>.</summary>
    public async Task<HostResult<Manifest>> AnalyzeAsync(
        string projectDir, AnalyzeOptions? options = null, CancellationToken ct = default)
    {
        options ??= new AnalyzeOptions();
        var stage = AnalyzeCompile(projectDir, options);
        if (stage.Failed is not null)
        {
            return stage.Failed;
        }

        IReadOnlyList<string> notices = stage.Notices;
        var messages = stage.Messages.ToList();
        var errors = new List<PzError>();
        IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas = null;
        IReadOnlyDictionary<NodeId, NodeLineage>? lineage = null;
        if (options.BindSchemas)
        {
            try
            {
                var dry = await SqlDryCompiler.RunAsync(stage.Dag!, stage.Loaded!.Extensions, ct, bindSchemas: true,
                        lockDown: options.Overlay is not null || Pz.Core.Loading.ProjectFiles.OverlayActive)
                    .ConfigureAwait(false);
                errors.AddRange(dry.Errors);
                messages.AddRange(dry.Warnings.Select(w => new HostMessage(HostMessageKind.Warning, w.Message, w)));
                schemas = dry.OutputSchemas;
                notices = [.. notices, .. ManifestBuilder.UnboundNotices(stage.Dag!, schemas)];
                (lineage, var lineageNotices) = BuildLineage(stage.Dag!, schemas, projectDir);
                notices = [.. notices, .. lineageNotices];
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.Data.Common.DbException
                or DllNotFoundException or TypeInitializationException)
            {
                notices = [.. notices, $"output schemas unavailable: the dry compile could not run ({ex.GetType().Name}: {ex.Message})"];
            }
        }

        messages.AddRange(notices.Skip(stage.Notices.Count).Select(n => new HostMessage(HostMessageKind.Notice, n)));
        return new HostResult<Manifest>(
            ManifestBuilder.Build(stage.Loaded!, stage.Anchored!, stage.Dag!, notices, stage.Referenced, projectDir, schemas, lineage),
            DiagnosticMapper.From(errors), messages);
    }

    /// <summary>Column lineage for the bound project. The parse tree comes from DuckDB's own parser; the observed
    /// schema of a contract-less source is read from the project's local latest run, if any, never from a state
    /// backend. Parser failures are notices: lineage is a convenience on top of an otherwise complete manifest.</summary>
    private static (IReadOnlyDictionary<NodeId, NodeLineage>? Lineage, IReadOnlyList<string> Notices) BuildLineage(
        CompiledDag dag, IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>> schemas, string projectDir)
    {
        try
        {
            Pz.Engine.Artifacts.PriorRun? prior = null;
            try
            {
                prior = Pz.Engine.Artifacts.RunResultsReader.ReadLatest(projectDir);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException)
            {
                // A run directory that cannot be read only costs star expansion over contract-less sources.
            }

            using var reader = new DuckDbSqlAstReader();
            var built = LineageBuilder.Build(dag, schemas, prior, reader);
            return (built.Lineage, built.Notices);
        }
        catch (Exception ex) when (ex is InvalidOperationException or System.Data.Common.DbException
            or DllNotFoundException or TypeInitializationException)
        {
            return (null, [$"lineage unavailable: the SQL parser could not run ({ex.GetType().Name}: {ex.Message})"]);
        }
    }

    private sealed record AnalyzeStage(
        PzProject? Loaded, PzProject? Anchored, CompiledDag? Dag, IReadOnlyList<string> Notices,
        IReadOnlyList<string>? Referenced, IReadOnlyList<HostMessage> Messages, HostResult<Manifest>? Failed);

    private static AnalyzeStage AnalyzeCompile(string projectDir, AnalyzeOptions options)
    {
        var (scope, overlayError) = ProjectOverlay.Apply(options.Overlay, projectDir);
        if (overlayError is not null)
        {
            return new AnalyzeStage(null, null, null, [], null, [],
                new HostResult<Manifest>(null, [DiagnosticMapper.From(overlayError)], []));
        }

        using (scope)
        {
            return AnalyzeCompileCore(projectDir, options);
        }
    }

    private static AnalyzeStage AnalyzeCompileCore(string projectDir, AnalyzeOptions options)
    {
        // Unsaved editor text never sees the machine's environment: it renders against placeholders.
        var overlay = ProjectFiles.OverlayActive;
        var permissive = options.Env == EnvPolicy.Permissive || overlay ? new PermissiveEnvironment() : null;
        IReadOnlyDictionary<string, string> env =
            permissive ?? options.Environment ?? ProjectSession.SnapshotEnvironment();
        static AnalyzeStage Failure(HostResult<Manifest> result) => new(null, null, null, [], null, [], result);

        PzProject project;
        try
        {
            project = ProjectLoader.Load(projectDir, env, options.VarOverrides);
        }
        catch (PzValidationException ex)
        {
            return Failure(new HostResult<Manifest>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal));
        }

        project = OverlayPosture.Pin(project, projectDir, env, out var postureChanged);
        var anchored = ProjectSession.AnchorTo(project, projectDir);
        var notices = new List<string>();
        if (postureChanged)
        {
            notices.Add(OverlayPosture.Notice);
        }

        CompiledDag dag;
        try
        {
            using var sqlAst = new DuckDbSqlAstReader();
            dag = DagCompiler.Compile(
                anchored,
                new RenderContext(anchored, options.RunId, options.RenderTime ?? DateTimeOffset.UnixEpoch)
                {
                    Env = env,
                    Untrusted = overlay,
                },
                notices, sqlAst);
        }
        catch (PzValidationException ex) when (!options.PartialOnCompileError)
        {
            return Failure(new HostResult<Manifest>(null, DiagnosticMapper.From(ex.Errors), [], ex.IsFatal));
        }
        catch (PzValidationException ex)
        {
            // The project loaded, so what it declares is still worth listing next to the errors.
            return Failure(new HostResult<Manifest>(
                ManifestBuilder.BuildPartial(project, anchored, notices, permissive?.Requested, projectDir),
                DiagnosticMapper.From(ex.Errors), [.. notices.Select(n => new HostMessage(HostMessageKind.Notice, n))], ex.IsFatal));
        }
        catch (Exception ex) when (ex is InvalidOperationException or System.Data.Common.DbException
            or DllNotFoundException or TypeInitializationException)
        {
            // The compiler's own preconditions and the native SQL parser failing are limits of this
            // analysis, not findings about the project: name them instead of throwing.
            return Failure(new HostResult<Manifest>(null,
                [DiagnosticMapper.From(new PzError(PzErrorCode.UnexpectedEngineFailure,
                    $"analysis could not compile this project: {ex.GetType().Name}: {ex.Message}",
                    null, null, "run `pz compile` for the full report; if it passes, the analysis host cannot reproduce it"))],
                []));
        }

        var messages = new List<HostMessage>();
        foreach (var warning in dag.Warnings)
        {
            messages.Add(new HostMessage(HostMessageKind.Warning, warning.Message, warning));
        }

        messages.AddRange(notices.Select(n => new HostMessage(HostMessageKind.Notice, n)));
        return new AnalyzeStage(project, anchored, dag, notices, permissive?.Requested, messages, null);
    }
}

/// <summary>Projects a compiled DAG onto the wire <see cref="Manifest"/>. The connection settings are the
/// part that needs care: only the location of a place is ever listed, never what opens it.</summary>
internal static partial class ManifestBuilder
{
    /// <summary>What a connector with no usable schema may reveal: where a thing is, nothing else.</summary>
    private static readonly HashSet<string> LocationKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "host", "port", "database", "bucket", "root", "path", "endpoint", "region", "account_name",
    };

    /// <summary>The only connection-string pairs kept (compared case-insensitively, spaces removed).</summary>
    private static readonly HashSet<string> LocationPairKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "server", "datasource", "address", "addr", "networkaddress", "host", "port", "database", "initialcatalog",
        "accountname", "endpoint", "blobendpoint", "queueendpoint", "tableendpoint", "fileendpoint", "dfsendpoint",
        "endpointsuffix", "defaultendpointsprotocol", "account", "warehouse", "schema", "db", "role", "region",
        "bucket", "container",
    };

    [GeneratedRegex(@"^[A-Za-z][A-Za-z0-9+.\-]*://")]
    private static partial Regex Scheme();

    private const string LockFileName = "pz.lock.json";

    public static Manifest Build(
        PzProject loaded, PzProject anchored, CompiledDag dag, IReadOnlyList<string> notices,
        IReadOnlyList<string>? referencedVariables, string projectDir,
        IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas = null,
        IReadOnlyDictionary<NodeId, NodeLineage>? lineage = null)
    {
        var pipelineFiles = anchored.Pipelines.ToDictionary(p => p.Name, p => p.FilePath, StringComparer.Ordinal);
        var registry = BuiltinConnectors.CreateRegistry();
        var nodes = dag.Nodes.Select(node => Node(node, pipelineFiles, registry, schemas, lineage)).ToList();
        var manifest = Declared(loaded, anchored, dag.Connections, dag.Nodes, notices, referencedVariables, projectDir, registry) with
        {
            Nodes = nodes,
        };
        return LineageGraph.PiiClosure(manifest);
    }

    /// <summary>What a project that loaded but did not compile still declares: no nodes, and the entities its YAML
    /// lists (a source() or sink() call site's own entity is only known once the pipelines render).</summary>
    public static Manifest BuildPartial(
        PzProject loaded, PzProject anchored, IReadOnlyList<string> notices,
        IReadOnlyList<string>? referencedVariables, string projectDir) =>
        Declared(loaded, anchored, anchored.Connections, [], notices, referencedVariables, projectDir,
            BuiltinConnectors.CreateRegistry());

    private static Manifest Declared(
        PzProject loaded, PzProject anchored, IReadOnlyList<ConnectionDef> effective, IReadOnlyList<DagNode> nodes,
        IReadOnlyList<string> notices, IReadOnlyList<string>? referencedVariables, string projectDir,
        Pz.Engine.Execution.ConnectorRegistry registry)
    {
        var loadedByName = loaded.Connections.ToDictionary(c => c.Name, StringComparer.Ordinal);
        var connections = effective
            .OrderBy(c => c.Name, StringComparer.Ordinal)
            .Select(c => new ManifestConnection
            {
                Name = c.Name,
                Connector = c.Connector,
                Settings = Settings(
                    loadedByName.TryGetValue(c.Name, out var authored) ? authored.Connection : c.Connection,
                    SchemaOf(registry, c.Connector)),
                File = c.FilePath,
                Entities = [.. Entities(c)],
                Description = c.Description,
                Owner = c.Owner,
            })
            .ToList();

        var readers = nodes
            .Where(n => n.Definition is SourceDatasetDef)
            .GroupBy(n => ((SourceDatasetDef)n.Definition).Source.Name + "\0" + ((SourceDatasetDef)n.Definition).Dataset.Name,
                StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.First().Id.Value, StringComparer.Ordinal);
        var cdc = effective
            .OrderBy(c => c.Name, StringComparer.Ordinal)
            .SelectMany(c => c.Datasets
                .Where(d => d.SyncMode?.Mode == Pz.Core.Model.SyncMode.Cdc)
                .OrderBy(d => d.Name, StringComparer.Ordinal)
                .Select(d => new ManifestCdcDataset
                {
                    Connection = c.Name,
                    Entity = d.Name,
                    Connector = c.Connector,
                    Slot = d.SyncMode!.Slot,
                    NodeId = readers.GetValueOrDefault(c.Name + "\0" + d.Name),
                }))
            .ToList();

        return new Manifest
        {
            Project = anchored.Name,
            Version = anchored.Version,
            GeneratedBy = "pz",
            Nodes = [],
            Connections = connections,
            Notices = [.. notices],
            ReferencedVariables = referencedVariables,
            Connectors = [.. anchored.Connectors
                .Where(r => !BuiltinConnectors.PackageIds.Contains(r.Package))
                .Select(r => new ManifestConnector { Id = r.Package, Version = r.Version })],
            LockFile = new ManifestLockFile
            {
                Present = File.Exists(Path.Combine(projectDir, LockFileName)),
                Path = LockFileName,
            },
            CdcDatasets = cdc,
            Docs = DocsOf(anchored),
            Vars = VarsOf(anchored),
        };
    }

    /// <summary>One notice per pipeline that could not be bound because an upstream has no columns.</summary>
    public static IEnumerable<string> UnboundNotices(
        CompiledDag dag, IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>> schemas)
    {
        var byId = dag.Nodes.ToDictionary(n => n.Id);
        foreach (var node in dag.Nodes.Where(n => n.Kind == NodeKind.Pipeline && !schemas.ContainsKey(n.Id)))
        {
            var missing = node.DependsOn
                .Where(d => !schemas.ContainsKey(d) && byId.ContainsKey(d))
                .Select(d => byId[d])
                .Select(d => d.Definition is SourceDatasetDef source
                    ? $"{source.Source.Name}.{source.Dataset.Name} has no columns: contract"
                    : $"pipeline '{d.Name}' has no bound output schema")
                .ToList();
            if (missing.Count > 0)
            {
                yield return $"output schema unavailable for pipeline '{node.Name}': upstream {string.Join("; ", missing)}";
            }
        }
    }

    private static ManifestNode Node(
        DagNode node, IReadOnlyDictionary<string, string> pipelineFiles,
        Pz.Engine.Execution.ConnectorRegistry registry,
        IReadOnlyDictionary<NodeId, IReadOnlyList<BoundColumn>>? schemas,
        IReadOnlyDictionary<NodeId, NodeLineage>? lineage)
    {
        var manifest = new ManifestNode
        {
            Id = node.Id.Value,
            Kind = node.Kind switch
            {
                NodeKind.SourceLoad => "source_load",
                NodeKind.Pipeline => "pipeline",
                NodeKind.Check => "check",
                NodeKind.SinkWrite => "sink_write",
                _ => node.Kind.ToString().ToLowerInvariant(),
            },
            Name = node.Name,
            Label = node.DisplayName,
            DependsOn = [.. node.DependsOn.Select(d => d.Value).OrderBy(v => v, StringComparer.Ordinal)],
            Tags = node.Definition is PipelineDef p ? p.Tags : [],
            OutputSchema = schemas is not null && schemas.TryGetValue(node.Id, out var columns)
                ? [.. columns.Select(c => new ManifestColumn { Name = c.Name, Type = c.DuckDbType, Nullable = c.Nullable })]
                : null,
            Lineage = lineage is not null && lineage.TryGetValue(node.Id, out var nodeLineage) ? nodeLineage : null,
        };

        return node.Definition switch
        {
            PipelineDef pipeline => WithIntent(manifest, pipeline) with { File = pipeline.FilePath, Materialization = pipeline.Materialization },
            SourceDatasetDef source => WithIntent(manifest, source.Source, source.Dataset.Name, source.Dataset) with
            {
                File = source.Source.FilePath, Connection = source.Source.Name, Entity = source.Dataset.Name,
                Connector = source.Source.Connector, Direction = "read",
                Options = Options(source.Dataset.Options, OptionSchema(registry, source.Source.Connector, write: false)),
            },
            SinkOutputDef sink => WithIntent(manifest, sink.Sink, sink.Output.Name, null) with
            {
                File = sink.Sink.FilePath, Connection = sink.Sink.Name, Entity = sink.Output.Name,
                Connector = sink.Sink.Connector, Direction = "write",
                Options = Options(sink.Output.Options, OptionSchema(registry, sink.Sink.Connector, write: true)),
                EventTime = sink.EventTime is { } eventTime
                    ? new ManifestEventTime { Column = eventTime.Column, Source = eventTime.Source }
                    : null,
            },
            CheckNodeDef check => manifest with
            {
                File = pipelineFiles.GetValueOrDefault(check.PipelineName),
                Check = Pz.Engine.Checks.CheckMetrics.Describe(check),
            },
            _ => manifest,
        };
    }

    /// <summary>The connection option names a builtin connector's schema declares, each with whether it is
    /// <c>writeOnly</c>; null for a connector the builtin registry does not know or whose schema declares no
    /// properties, which makes the caller fail closed.</summary>
    private static Dictionary<string, bool>? SchemaOf(Pz.Engine.Execution.ConnectorRegistry registry, string connector)
    {
        var schemaText = registry.TryGetSource(connector, out var source) ? source.ConnectionConfigSchema
            : registry.TryGetSink(connector, out var sink) ? sink.ConnectionConfigSchema
            : null;
        if (string.IsNullOrWhiteSpace(schemaText))
        {
            return null;
        }

        try
        {
            using var doc = JsonDocument.Parse(schemaText);
            if (!doc.RootElement.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var result = new Dictionary<string, bool>(StringComparer.Ordinal);
            foreach (var p in props.EnumerateObject())
            {
                result[p.Name] = p.Value.ValueKind == JsonValueKind.Object
                    && p.Value.TryGetProperty("writeOnly", out var w) && w.ValueKind == JsonValueKind.True;
            }

            return result.Count == 0 ? null : result;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>Scalar options the schema declares and does not mark <c>writeOnly</c>, as text with credentials
    /// stripped out of the value; with no schema information, only the fixed location keys.</summary>
    private static Dictionary<string, string> Settings(
        IReadOnlyDictionary<string, object?> options, Dictionary<string, bool>? schema)
    {
        var settings = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (key, value) in options.OrderBy(o => o.Key, StringComparer.Ordinal))
        {
            var allowed = schema is null
                ? LocationKeys.Contains(key)
                : schema.TryGetValue(key, out var writeOnly) && !writeOnly;
            if (!allowed)
            {
                continue;
            }

            var text = value switch
            {
                string s => StripCredentials(s),
                bool b => b ? "true" : "false",
                int or long or short or byte or double or float or decimal =>
                    Convert.ToString(value, CultureInfo.InvariantCulture),
                _ => null,
            };
            if (text is not null)
            {
                settings[key] = text;
            }
        }

        return settings;
    }

    /// <summary>Removes URI userinfo and secret query parameters, and reduces a connection string to its
    /// location pairs. A deny-list would miss whatever secret key name a driver invents next, so connection
    /// strings are an allow-list of pair names.</summary>
    internal static string StripCredentials(string value)
    {
        if (Scheme().Match(value) is { Success: true } scheme)
        {
            var semi = value.IndexOf(';');
            if (semi >= 0 && value.IndexOf('=', semi) >= 0)
            {
                // `x://host;Database=dw`: the URL part and its pairs are stripped separately. A '@' before the
                // first pair's '=' may close userinfo whose password holds ';', so only the pairs are kept then.
                var pairs = StripPairs(value[(semi + 1)..]);
                if (value[(semi + 1)..value.IndexOf('=', semi)].Contains('@'))
                {
                    return pairs;
                }

                var url = StripUrl(value[..semi], scheme.Length);
                return pairs.Length == 0 ? url : url + ";" + pairs;
            }

            return StripUrl(value, scheme.Length);
        }

        value = StripQuery(value);
        return value.Contains('=') && value.Contains(';') ? StripPairs(value) : value;
    }

    /// <summary>Drops everything between <c>://</c> and the last '@': a password may hold an unencoded '/', '?',
    /// '#' or '@', so the authority cannot be delimited reliably, and over-stripping is the safe side.</summary>
    private static string StripUrl(string value, int schemeLength)
    {
        var at = value.LastIndexOf('@');
        return StripQuery(at < schemeLength ? value : value[..schemeLength] + value[(at + 1)..]);
    }

    /// <summary>Drops the whole query string. Signed URLs carry their credential under whatever parameter name
    /// the service chose (<c>sig</c>, <c>sas</c>, <c>X-Goog-Signature</c>, …), so no list of names is complete;
    /// a manifest names a location, and the path is enough for that.</summary>
    private static string StripQuery(string value)
    {
        var q = value.IndexOf('?');
        return q < 0 ? value : value[..q];
    }

    private static string StripPairs(string value) => string.Join(';',
        value.Split(';')
            .Select(p => p.Split('=', 2))
            .Where(p => p.Length == 2
                && LocationPairKeys.Contains(p[0].Replace(" ", "", StringComparison.Ordinal).Trim())
                && !p[1].Contains('@'))
            .Select(p => p[0].Trim() + "=" + p[1].Trim()));
}
