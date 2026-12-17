using System.Xml.Linq;
using Pz.Core.Model;
using Pz.Engine.Artifacts;
using Pz.Engine.State;

namespace Pz.Host.Tests;

public sealed class PzHostTests
{
    private static PzProject Minimal() => new(
        "demo", "1.0", new EngineConfig(), new Dictionary<string, object?>(),
        Connectors: [], Connections: [], Pipelines: []);

    [Fact]
    public async Task OpenRegistryAsync_returns_the_builtin_connectors_and_the_lease_disposes_cleanly()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var lease = await new PzHost().OpenRegistryAsync(Minimal(), dir, null, CancellationToken.None);

            Assert.Null(lease.Hosts);
            foreach (var name in new[] { "localfiles", "postgres", "s3", "sqlserver", "http", "duckdb" })
            {
                Assert.Contains(name, lease.Registry.Sources.Keys);
                Assert.Contains(name, lease.Registry.Sinks.Keys);
            }

            await lease.DisposeAsync();
            await lease.DisposeAsync();
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task OpenRegistryAsync_honours_a_cancelled_token()
    {
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            new PzHost().OpenRegistryAsync(Minimal(), "/tmp/p", null, cts.Token));
    }

    [Fact]
    public void OpenState_on_a_project_with_no_state_block_gives_the_local_stores()
    {
        var stores = new PzHost().OpenState(Minimal(), "/tmp/p");

        Assert.IsType<WatermarkStore>(stores.Watermarks);
        Assert.IsType<SyncStateStore>(stores.SyncState);
        Assert.IsType<LocalRunArtifactStore>(stores.Artifacts);
        Assert.Null(stores.Events);
        Assert.Equal("local (default)", stores.Description);
        stores.EnsureSchema();
    }

    [Fact]
    public void Host_references_neither_the_cli_nor_the_mcp_server()
    {
        var csproj = Path.Combine(FindRepoRoot(), "src", "Pz.Host", "Pz.Host.csproj");
        var references = XDocument.Load(csproj).Descendants("ProjectReference")
            .Select(e => (string)e.Attribute("Include")!)
            .ToArray();

        Assert.NotEmpty(references);
        Assert.DoesNotContain(references, r => r.Contains("Pz.Cli", StringComparison.Ordinal));
        Assert.DoesNotContain(references, r => r.Contains("Pz.Mcp", StringComparison.Ordinal));
    }

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("Pz.slnx not found above the test output");
    }
}
