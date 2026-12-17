using Pz.Host;
using System.CommandLine;
using System.Reflection;
using Pz.Connectors.Abstractions;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Mcp;
using Pz.Engine.Execution;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

/// <summary>`pz connectors`: builds the registry exactly like `run`/`plan`
/// (<see cref="PzHost.OpenRegistryAsync"/> -- builtins + restored per lock, drift rules
/// honored; a drifted lock is refused with the same PZ0321 remediation, since this is a read-only
/// reporting verb, not a bypass) and prints one row per registered connector: `name package version
/// tiers capabilities`.</summary>
internal static class ConnectorsCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var command = new Command("connectors", "List every registered connector (builtin + restored) and its capabilities/tiers");
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Json);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            ct,
            parseResult.GetValue(SharedOptions.Json)));
        return command;
    }

    private static readonly string PzInformationalVersion =
        typeof(ConnectorsCommand).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()
            ?.InformationalVersion ?? "unknown";

    internal static async Task<int> Execute(string projectDir, string? varsJson, CancellationToken ct, bool json = false)
    {
        try
        {
            var env = SharedInputHelpers.SnapshotEnvironment();
            var overrides = SharedInputHelpers.ParseVars(varsJson);
            var project = ProjectLoader.Load(projectDir, env, overrides);

            var (registry, host) = await new PzHost().OpenRegistryAsync(
                project, projectDir, new RegistryOptions(OnMessage: SharedInputHelpers.PrintAdvisory), ct);
            await using var connectorHost = host;

            var hostedVersions = host?.Installed.ToDictionary(i => i.Name, i => i.Version, StringComparer.Ordinal)
                ?? new Dictionary<string, string>(StringComparer.Ordinal);
            var hostedSdks = host?.InstalledSdks ?? new Dictionary<string, ConnectorManifestSdk?>(StringComparer.Ordinal);
            var hostedPackage = DescribeHostedPackage(project, host);

            var names = registry.Sources.Keys
                .Union(registry.Sinks.Keys, StringComparer.Ordinal)
                .OrderBy(n => n, StringComparer.Ordinal);

            var entries = new List<ConnectorRow>();
            foreach (var name in names)
            {
                registry.Sources.TryGetValue(name, out var source);
                registry.Sinks.TryGetValue(name, out var sink);
                IConnector? connector = source is not null ? source : sink;
                var capabilities = connector?.Capabilities ?? ConnectorCapabilities.None;

                var builtin = !hostedVersions.ContainsKey(name);
                var (package, version) = builtin
                    ? ("pz (builtin)", PzInformationalVersion)
                    : (hostedPackage, hostedVersions[name]);
                entries.Add(new ConnectorRow(name, package, version, builtin,
                    FormatSdk(hostedSdks.GetValueOrDefault(name)), source, sink, capabilities));
            }

            if (json)
            {
                SharedInputHelpers.WriteJson(ToJson(entries));
                return ExitCodes.Ok;
            }

            Console.WriteLine($"{"name",-14} {"package",-28} {"version",-16} {"tiers",-18} {"sdk",-24} capabilities");
            foreach (var e in entries)
            {
                var tiers = FormatTiers(e.Source, e.Sink, e.Capabilities);
                Console.WriteLine(
                    $"{e.Name,-14} {e.Package,-28} {e.Version,-16} {tiers,-18} {e.Sdk,-24} {FormatCapabilities(e.Capabilities)}");
            }

            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors(ex.Errors));
            }
            else
            {
                SharedInputHelpers.WriteErrors(ex.Errors);
            }

            return ExitCodes.ConfigError;
        }
    }

    private sealed record ConnectorRow(
        string Name, string Package, string Version, bool Builtin, string Sdk,
        ISourceConnector? Source, ISinkConnector? Sink, ConnectorCapabilities Capabilities);

    /// <summary>The `connectors` envelope: <c>{connectors:[{name, package, version, builtin, sdk,
    /// capabilities:[…], tiers:{source?, sink?}}]}</c>, the same facts as the text table. <c>sdk</c> is
    /// null for a builtin (or a manifest that predates the field); a side the connector is not
    /// registered under is absent from <c>tiers</c>; <c>tiers</c> values are the table's
    /// <c>native+universal</c> / <c>native-only</c> / <c>universal</c> tokens.</summary>
    private static string ToJson(IReadOnlyList<ConnectorRow> rows) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            json.WriteStartArray("connectors");
            foreach (var row in rows)
            {
                json.WriteStartObject();
                json.WriteString("name", row.Name);
                json.WriteString("package", row.Package);
                json.WriteString("version", row.Version);
                json.WriteBoolean("builtin", row.Builtin);
                if (row.Sdk == "-") { json.WriteNull("sdk"); } else { json.WriteString("sdk", row.Sdk); }
                json.WriteStartArray("capabilities");
                foreach (var flag in Enum.GetValues<ConnectorCapabilities>()
                    .Where(f => f != ConnectorCapabilities.None && row.Capabilities.HasFlag(f)))
                {
                    json.WriteStringValue(flag.ToString());
                }

                json.WriteEndArray();
                json.WriteStartObject("tiers");
                if (row.Source is not null)
                {
                    json.WriteString("source", SourceTier(row.Source, row.Capabilities));
                }

                if (row.Sink is not null)
                {
                    json.WriteString("sink", SinkTier(row.Sink, row.Capabilities));
                }

                json.WriteEndObject();
                json.WriteEndObject();
            }

            json.WriteEndArray();
            json.WriteEndObject();
        });

    private static string SourceTier(ISourceConnector source, ConnectorCapabilities capabilities) =>
        capabilities.HasFlag(ConnectorCapabilities.NativeScan)
            ? (source is INativeOnlySource ? "native-only" : "native+universal")
            : "universal";

    private static string SinkTier(ISinkConnector sink, ConnectorCapabilities capabilities) =>
        capabilities.HasFlag(ConnectorCapabilities.NativeCopy)
            ? (sink is INativeOnlySink ? "native-only" : "native+universal")
            : "universal";

    /// <summary>Tiers rule: source side -- <see cref="ConnectorCapabilities.NativeScan"/>
    /// gives "native+universal" unless the connector is <see cref="INativeOnlySource"/>, in which case
    /// there is no universal fallback at all and the token is "native-only"; the absence of
    /// <c>NativeScan</c> gives "universal" alone. Sink side -- <see
    /// cref="ConnectorCapabilities.NativeCopy"/> gives "native+universal" unless the connector is
    /// <see cref="INativeOnlySink"/>, in which case there is no universal fallback at all and the token
    /// is "native-only"; the absence of <c>NativeCopy</c> gives "universal" alone. Only sides the
    /// connector is actually registered under (source and/or sink) are rendered.</summary>
    private static string FormatTiers(ISourceConnector? source, ISinkConnector? sink, ConnectorCapabilities capabilities)
    {
        var parts = new List<string>();
        if (source is not null)
        {
            parts.Add("src:" + SourceTier(source, capabilities));
        }

        if (sink is not null)
        {
            parts.Add("snk:" + SinkTier(sink, capabilities));
        }

        return string.Join(" ", parts);
    }

    /// <summary>"-" for a builtin (no SDK layer at all) or a connector whose manifest predates this
    /// field; "Name Version" otherwise.</summary>
    private static string FormatSdk(ConnectorManifestSdk? sdk) =>
        sdk is { Name.Length: > 0 } ? $"{sdk.Name} {sdk.Version}" : "-";

    private static string FormatCapabilities(ConnectorCapabilities capabilities)
    {
        if (capabilities == ConnectorCapabilities.None)
        {
            return "-";
        }

        var flags = Enum.GetValues<ConnectorCapabilities>()
            .Where(f => f != ConnectorCapabilities.None && capabilities.HasFlag(f))
            .Select(f => f.ToString());
        return string.Join(",", flags);
    }

    /// <summary>Best-effort package attribution for a hosted connector: the host's <c>Installed</c>
    /// reports each connector's manifest name and package version (see <see
    /// cref="ConnectorRegistryFactory"/>), not which restored package registered it, so this names the
    /// sole declared non-builtin package when there is exactly one (the common case), mirroring
    /// <c>ConnectorRegistryFactory.DescribePackages</c>'s same-ambiguity precedent.</summary>
    private static string DescribeHostedPackage(PzProject project, ConnectorHosts? host)
    {
        if (host is null)
        {
            return string.Empty;
        }

        var nonBuiltin = project.Connectors
            .Where(c => !BuiltinConnectors.PackageIds.Contains(c.Package))
            .Select(c => c.Package)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(p => p, StringComparer.Ordinal)
            .ToArray();

        return nonBuiltin.Length switch
        {
            0 => string.Empty,
            1 => nonBuiltin[0],
            _ => "one of " + string.Join(", ", nonBuiltin),
        };
    }
}
