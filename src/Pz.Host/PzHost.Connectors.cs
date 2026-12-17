using System.Reflection;
using Pz.Connectors.Abstractions;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.PackageManagement.Hosting;

namespace Pz.Host;

/// <summary>One connector as the registry knows it. <see cref="SourceTier"/>/<see cref="SinkTier"/> are the
/// <c>native+universal</c> / <c>native-only</c> / <c>universal</c> tokens, null for a side the connector is not
/// registered under; <see cref="Sdk"/> is null for a builtin or a manifest that predates the field.</summary>
public sealed record ConnectorListing(
    string Name, string Package, string Version, bool Builtin, ConnectorManifestSdk? Sdk,
    string? SourceTier, string? SinkTier, ConnectorCapabilities Capabilities);

public sealed partial class PzHost
{
    private static readonly string PzInformationalVersion =
        typeof(PzHost).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()
            ?.InformationalVersion ?? "unknown";

    /// <summary>Every connector registered for this project (builtins plus restored packages), sorted by name.
    /// A <see cref="PzValidationException"/> (load, vars, lock or host failure) becomes
    /// <see cref="HostResult{T}.Errors"/>.</summary>
    public async Task<HostResult<IReadOnlyList<ConnectorListing>>> ListConnectorsAsync(
        string projectDir, string? varsJson, Action<HostMessage>? onMessage, CancellationToken ct)
    {
        try
        {
            var env = ProjectSession.SnapshotEnvironment();
            var overrides = VarOverrides.Parse(varsJson);
            var project = ProjectLoader.Load(projectDir, env, overrides);

            var (registry, host) = await OpenRegistryAsync(
                project, projectDir, new RegistryOptions(OnMessage: onMessage), ct);
            await using var connectorHost = host;

            var hostedVersions = host?.Installed.ToDictionary(i => i.Name, i => i.Version, StringComparer.Ordinal)
                ?? new Dictionary<string, string>(StringComparer.Ordinal);
            var hostedSdks = host?.InstalledSdks ?? new Dictionary<string, ConnectorManifestSdk?>(StringComparer.Ordinal);
            var hostedPackage = DescribeHostedPackage(project, host);

            var names = registry.Sources.Keys
                .Union(registry.Sinks.Keys, StringComparer.Ordinal)
                .OrderBy(n => n, StringComparer.Ordinal);

            var entries = new List<ConnectorListing>();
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
                entries.Add(new ConnectorListing(name, package, version, builtin,
                    hostedSdks.GetValueOrDefault(name),
                    source is null ? null : SourceTier(source, capabilities),
                    sink is null ? null : SinkTier(sink, capabilities), capabilities));
            }

            return new HostResult<IReadOnlyList<ConnectorListing>>(entries, [], []);
        }
        catch (PzValidationException ex)
        {
            return new HostResult<IReadOnlyList<ConnectorListing>>(null, ex.Errors, [], ex.IsFatal);
        }
    }

    private static string SourceTier(ISourceConnector source, ConnectorCapabilities capabilities) =>
        capabilities.HasFlag(ConnectorCapabilities.NativeScan)
            ? (source is INativeOnlySource ? "native-only" : "native+universal")
            : "universal";

    private static string SinkTier(ISinkConnector sink, ConnectorCapabilities capabilities) =>
        capabilities.HasFlag(ConnectorCapabilities.NativeCopy)
            ? (sink is INativeOnlySink ? "native-only" : "native+universal")
            : "universal";

    /// <summary>Best-effort package attribution for a hosted connector: the host's <c>Installed</c>
    /// reports each connector's manifest name and package version, not which restored package registered it, so
    /// this names the sole declared non-builtin package when there is exactly one (the common case).</summary>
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
