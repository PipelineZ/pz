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
/// so an analysis, and every node id derived from it, is the same every time.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record AnalyzeOptions(
    IReadOnlyDictionary<string, string>? Environment = null,
    EnvPolicy Env = EnvPolicy.Strict,
    string RunId = "analysis",
    DateTimeOffset? RenderTime = null);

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
    /// and, for the notices, in <see cref="Manifest.Notices"/>.</summary>
    public HostResult<Manifest> Analyze(string projectDir, AnalyzeOptions? options = null)
    {
        options ??= new AnalyzeOptions();
        var permissive = options.Env == EnvPolicy.Permissive ? new PermissiveEnvironment() : null;
        IReadOnlyDictionary<string, string> env =
            permissive ?? options.Environment ?? ProjectSession.SnapshotEnvironment();

        try
        {
            var project = ProjectLoader.Load(projectDir, env);
            var anchored = ProjectSession.AnchorTo(project, projectDir);
            var notices = new List<string>();
            CompiledDag dag;
            try
            {
                using var sqlAst = new DuckDbSqlAstReader();
                dag = DagCompiler.Compile(
                    anchored,
                    new RenderContext(anchored, options.RunId, options.RenderTime ?? DateTimeOffset.UnixEpoch) { Env = env },
                    notices, sqlAst);
            }
            catch (Exception ex) when (ex is InvalidOperationException or System.Data.Common.DbException
                or DllNotFoundException or TypeInitializationException)
            {
                // The compiler's own preconditions and the native SQL parser failing are limits of this
                // analysis, not findings about the project: name them instead of throwing.
                return new HostResult<Manifest>(null,
                    [new PzError(PzErrorCode.UnexpectedEngineFailure,
                        $"analysis could not compile this project: {ex.GetType().Name}: {ex.Message}",
                        null, null, "run `pz compile` for the full report; if it passes, the analysis host cannot reproduce it")],
                    []);
            }

            var messages = new List<HostMessage>();
            foreach (var warning in dag.Warnings)
            {
                messages.Add(new HostMessage(HostMessageKind.Warning, warning.Message, warning));
            }

            messages.AddRange(notices.Select(n => new HostMessage(HostMessageKind.Notice, n)));
            return new HostResult<Manifest>(
                ManifestBuilder.Build(project, anchored, dag, notices, permissive?.Requested), [], messages);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<Manifest>(null, ex.Errors, [], ex.IsFatal);
        }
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

    private static readonly HashSet<string> SecretQueryParameters = new(StringComparer.OrdinalIgnoreCase)
    {
        "sig", "sv", "se", "sp", "st", "sr", "token", "key", "password", "secret", "sharedaccesssignature",
        "access_token", "client_secret", "api_key", "apikey", "pwd", "signature",
        "x-amz-signature", "x-amz-credential", "x-amz-security-token",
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

    public static Manifest Build(
        PzProject loaded, PzProject anchored, CompiledDag dag, IReadOnlyList<string> notices,
        IReadOnlyList<string>? referencedVariables)
    {
        var pipelineFiles = anchored.Pipelines.ToDictionary(p => p.Name, p => p.FilePath, StringComparer.Ordinal);
        var nodes = dag.Nodes.Select(node => Node(node, pipelineFiles)).ToList();

        var registry = BuiltinConnectors.CreateRegistry();
        var loadedByName = loaded.Connections.ToDictionary(c => c.Name, StringComparer.Ordinal);
        var connections = dag.Connections
            .OrderBy(c => c.Name, StringComparer.Ordinal)
            .Select(c => new ManifestConnection
            {
                Name = c.Name,
                Connector = c.Connector,
                Settings = Settings(
                    loadedByName.TryGetValue(c.Name, out var authored) ? authored.Connection : c.Connection,
                    SchemaOf(registry, c.Connector)),
            })
            .ToList();

        return new Manifest
        {
            Project = anchored.Name,
            Version = anchored.Version,
            GeneratedBy = "pz",
            Nodes = nodes,
            Connections = connections,
            Notices = [.. notices],
            ReferencedVariables = referencedVariables,
        };
    }

    private static ManifestNode Node(DagNode node, IReadOnlyDictionary<string, string> pipelineFiles)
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
            DependsOn = [.. node.DependsOn.Select(d => d.Value).OrderBy(v => v, StringComparer.Ordinal)],
            Tags = node.Definition is PipelineDef p ? p.Tags : [],
        };

        return node.Definition switch
        {
            PipelineDef pipeline => manifest with { File = pipeline.FilePath },
            SourceDatasetDef source => manifest with
            {
                File = source.Source.FilePath, Connection = source.Source.Name, Entity = source.Dataset.Name,
                Connector = source.Source.Connector, Direction = "read",
            },
            SinkOutputDef sink => manifest with
            {
                File = sink.Sink.FilePath, Connection = sink.Sink.Name, Entity = sink.Output.Name,
                Connector = sink.Sink.Connector, Direction = "write",
            },
            CheckNodeDef check => manifest with { File = pipelineFiles.GetValueOrDefault(check.PipelineName) },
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

    private static string StripQuery(string value)
    {
        var q = value.IndexOf('?');
        if (q < 0)
        {
            return value;
        }

        var kept = value[(q + 1)..].Split('&')
            .Where(p => !SecretQueryParameters.Contains(p.Split('=', 2)[0].Trim()))
            .ToList();
        return kept.Count == 0 ? value[..q] : value[..q] + "?" + string.Join('&', kept);
    }

    private static string StripPairs(string value) => string.Join(';',
        value.Split(';')
            .Select(p => p.Split('=', 2))
            .Where(p => p.Length == 2
                && LocationPairKeys.Contains(p[0].Replace(" ", "", StringComparison.Ordinal).Trim())
                && !p[1].Contains('@'))
            .Select(p => p[0].Trim() + "=" + p[1].Trim()));
}
