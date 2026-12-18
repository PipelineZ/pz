using System.Runtime.InteropServices;
using Pz.Core.Validation;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.Restore;
using Pz.TestSupport;

namespace Pz.Host.Tests;

/// <summary>Packs the fake connector fixtures into a local feed once and resolves them into a lock.</summary>
public sealed class LockFeedFixture : IAsyncLifetime
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "pz-host-tests", "lockfeed-" + Guid.NewGuid().ToString("N"));

    public string FeedDir => Path.Combine(_root, "feed");
    public LockFile Lock { get; private set; } = null!;
    public string Rid { get; } = RuntimeInformation.RuntimeIdentifier;

    public async Task InitializeAsync()
    {
        Directory.CreateDirectory(FeedDir);
        LocalFeed.Pack(FeedDir, "FakeTransitiveDep", version: null);
        LocalFeed.Pack(FeedDir, "FakeSourceConnector", "1.2.3", versionProperty: "FakeSourceConnectorVersion");
        var resolved = await NuGetResolver.ResolveAsync(
            [new ConnectorPackageRef("FakeSourceConnector", "1.2.3")], [FeedDir], Rid, Path.Combine(_root, "dl"));
        Lock = resolved.Lock;
    }

    public Task DisposeAsync()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best-effort cleanup */ }
        return Task.CompletedTask;
    }

    public byte[] LockBytes(LockFile lockFile)
    {
        var path = Path.Combine(_root, Guid.NewGuid().ToString("N") + ".lock.json");
        LockFileWriter.Write(lockFile, path);
        return File.ReadAllBytes(path);
    }
}

public sealed class RestoreFromLockTests(LockFeedFixture feed) : IClassFixture<LockFeedFixture>, IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private RestoreFromLockRequest Request(byte[] lockBytes) => new(
        lockBytes, feed.Rid, Path.Combine(_work, "cache"), Path.Combine(_work, "packages"), [feed.FeedDir]);

    [Fact]
    public async Task A_committed_lock_materializes_its_packages_and_writes_nothing_else()
    {
        var messages = new List<HostMessage>();

        var result = await new PzHost().RestoreFromLockAsync(
            Request(feed.LockBytes(feed.Lock)), messages.Add, CancellationToken.None);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        Assert.Equal(feed.Lock.Packages.Count, result.Value!.Restored);
        Assert.True(Directory.Exists(Path.Combine(_work, "packages", "FakeSourceConnector", "1.2.3", "lib")));
        Assert.Contains(messages, m => m.Text.StartsWith("restored FakeSourceConnector 1.2.3", StringComparison.Ordinal));
        Assert.Equal(result.Messages, messages);
        Assert.Empty(Directory.EnumerateFiles(_work, "pz.lock.json", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task A_package_whose_content_differs_from_the_locked_sha512_is_refused()
    {
        var tampered = feed.Lock with
        {
            Packages = [.. feed.Lock.Packages.Select(p => p with { Sha512 = new string('0', 128) })],
        };

        var result = await new PzHost().RestoreFromLockAsync(
            Request(feed.LockBytes(tampered)), null, CancellationToken.None);

        Assert.False(result.Ok);
        Assert.Equal(PzErrorCode.LockedPackageChanged, Assert.Single(result.Errors).Code);
        Assert.Null(result.Value);
        Assert.False(Directory.Exists(Path.Combine(_work, "packages", "FakeSourceConnector")));
    }

    [Fact]
    public async Task A_lock_from_an_older_schema_or_a_malformed_one_is_lock_drift()
    {
        var older = System.Text.Encoding.UTF8.GetBytes("""{"version":1,"rid":"linux-x64","packages":[]}""");
        var garbage = System.Text.Encoding.UTF8.GetBytes("not json");

        foreach (var bytes in new[] { older, garbage })
        {
            var result = await new PzHost().RestoreFromLockAsync(Request(bytes), null, CancellationToken.None);

            Assert.False(result.Ok);
            Assert.Equal(PzErrorCode.LockDrift, Assert.Single(result.Errors).Code);
        }
    }
}
