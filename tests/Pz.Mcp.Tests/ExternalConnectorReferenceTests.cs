using System.Runtime.InteropServices;
using System.Text.Json;
using Pz.Mcp.Handlers;
using Pz.PackageManagement.Restore;

namespace Pz.Mcp.Tests;

/// <summary>pz_connector_reference over connectors that live in their own process, whose schemas exist only once that
/// process has answered. The peer is <c>tests/fixtures/PcpFakeConnector</c>, a real LocalFilesConnector behind PCP.</summary>
[Trait("Category", "Pcp")]
public sealed class ExternalConnectorReferenceTests : IDisposable
{
    private const string Version = "1.0.0";
    // The name the fixture answers its handshake with; any other is refused.
    private const string Served = "localfiles-pcp";

    // Short: a unix socket path has about 104 bytes.
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pzr" + Guid.NewGuid().ToString("N")[..8]);
    private readonly List<LockedPackage> _packages = [];

    [SkippableFact]
    public async Task An_external_connector_answers_with_the_schemas_it_publishes()
    {
        SkipOnWindows();
        Package(Served, $"exec \"{Fixture()}\" \"$@\"");

        var connectors = await ReferenceAsync(Served, "localfiles");

        var external = connectors[Served];
        Assert.False(external.TryGetProperty("error", out _), external.GetRawText());
        foreach (var schema in new[] { "connection_schema", "dataset_schema" })
        {
            Assert.Equal(connectors["localfiles"].GetProperty(schema).GetRawText(), external.GetProperty(schema).GetRawText());
        }

        // The fixture describes no write options, which is a missing field and not an empty schema.
        Assert.False(external.TryGetProperty("output_schema", out _));
    }

    [SkippableFact]
    public async Task A_connector_that_cannot_start_reports_its_error_and_the_others_still_answer()
    {
        SkipOnWindows();
        Package(Served, $"exec \"{Fixture()}\" \"$@\"");
        Package("broken", "echo 'no such library' >&2; exit 1");

        var connectors = await ReferenceAsync(Served, "localfiles", "broken");

        Assert.StartsWith("PZ03", connectors["broken"].GetProperty("error").GetProperty("code").GetString(), StringComparison.Ordinal);
        Assert.NotEmpty(connectors["broken"].GetProperty("error").GetProperty("message").GetString()!);
        Assert.False(connectors["broken"].TryGetProperty("connection_schema", out _));
        Assert.True(connectors[Served].TryGetProperty("connection_schema", out _));
        Assert.True(connectors["localfiles"].TryGetProperty("connection_schema", out _));
    }

    private static void SkipOnWindows() =>
        Skip.If(OperatingSystem.IsWindows(), "the staged entrypoint is a #!/bin/sh script, which is POSIX-only");

    private async Task<Dictionary<string, JsonElement>> ReferenceAsync(params string[] connectors)
    {
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: external\nversion: 0.1.0\nconnectors:\n" +
            string.Concat(_packages.Select(p => $"  - package: {p.Id}\n    version: {p.Version}\n")));
        File.WriteAllText(Path.Combine(_dir, "connections.yml"),
            string.Concat(connectors.Select(c => $"c_{c.Replace('-', '_')}:\n  connector: {c}\n")));
        LockFileWriter.Write(new LockFile(LockFileWriter.CurrentVersion, RuntimeInformation.RuntimeIdentifier, _packages),
            Path.Combine(_dir, "pz.lock.json"));

        var json = JsonDocument.Parse(await IntrospectTools.ConnectorReferenceAsync(_dir, new Pz.Host.PzHost(), CancellationToken.None));
        Assert.True(json.RootElement.GetProperty("ok").GetBoolean(), json.RootElement.GetRawText());
        return json.RootElement.GetProperty("result").GetProperty("connectors").EnumerateArray()
            .ToDictionary(c => c.GetProperty("name").GetString()!);
    }

    /// <summary>What `pz restore` leaves behind for an external connector: a manifest and an executable.</summary>
    private void Package(string connector, string script)
    {
        var id = "Test." + connector;
        var package = Path.Combine(_dir, ".pz", "packages", id, Version);
        Directory.CreateDirectory(Path.Combine(package, "bin"));
        var entrypoint = Path.Combine(package, "bin", "connector");
        File.WriteAllText(entrypoint, $"#!/bin/sh\n{script}\n");
        if (!OperatingSystem.IsWindows())
        {
            File.SetUnixFileMode(entrypoint, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }

        File.WriteAllText(Path.Combine(package, "pz.connector.json"), JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["name"] = connector,
            ["protocolMajorMin"] = 1,
            ["protocolMajorMax"] = 1,
            ["capabilities"] = new[] { "NativeScan", "NativeCopy", "ReplaceWrites", "BoundedWindow", "PartitionedRead", "NestedTypes" },
            ["runtime"] = "process",
            ["entrypoints"] = new Dictionary<string, string> { [RuntimeInformation.RuntimeIdentifier] = "bin/connector" },
        }));
        _packages.Add(new LockedPackage(id, Version, "sha512-fixture", new LockedAssets([], [])));
    }

    private static string Fixture()
    {
        var output = new DirectoryInfo(AppContext.BaseDirectory);
        return Path.Combine(output.Parent!.Parent!.Parent!.Parent!.FullName, "fixtures", "PcpFakeConnector", "bin",
            output.Parent!.Name, output.Name, "PcpFakeConnector");
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }
}
