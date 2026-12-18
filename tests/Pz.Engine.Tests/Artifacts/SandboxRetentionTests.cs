using Pz.Engine.Artifacts;
using Pz.Engine.Execution;

namespace Pz.Engine.Tests.Artifacts;

public class SandboxRetentionTests : IDisposable
{
    private readonly string _project = Path.Combine(Path.GetTempPath(), "pz-sbx-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_project))
        {
            Directory.Delete(_project, recursive: true);
        }
    }

    private string Make(string id)
    {
        var dir = Path.Combine(_project, ".pz", "sandbox", id);
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "change_report.json"), "{}");
        return dir;
    }

    [Fact]
    public void A_missing_sandbox_root_is_an_empty_sweep()
    {
        var sweep = SandboxRetention.Sweep(_project, SandboxRetention.KeepLast, dryRun: false);
        Assert.Empty(sweep.Removed);
        Assert.Empty(sweep.Failed);
    }

    [Fact]
    public void Keeps_the_newest_runs_by_id_and_removes_the_rest()
    {
        var dirs = Enumerable.Range(1, 7).Select(i => Make($"20260101T00000{i}Z-a")).ToList();

        var sweep = SandboxRetention.Sweep(_project, keep: 5, dryRun: false);

        Assert.Equal(["20260101T000002Z-a", "20260101T000001Z-a"], sweep.Removed);
        Assert.False(Directory.Exists(dirs[0]));
        Assert.False(Directory.Exists(dirs[1]));
        Assert.All(dirs.Skip(2), d => Assert.True(Directory.Exists(d)));
        Assert.True(sweep.BytesFreed > 0);
    }

    [Fact]
    public void A_dry_run_deletes_nothing_and_a_live_run_is_never_touched()
    {
        var old = Make("20260101T000001Z-a");
        var live = Make("20260101T000002Z-a");
        var newest = Make("20260101T000003Z-a");

        using (RunDirLock.Acquire(live))
        {
            var dry = SandboxRetention.Sweep(_project, keep: 0, dryRun: true);
            Assert.Equal(["20260101T000003Z-a", "20260101T000001Z-a"], dry.Removed);
            Assert.Equal(["20260101T000002Z-a"], dry.Live);
            Assert.True(Directory.Exists(old));

            SandboxRetention.Sweep(_project, keep: 0, dryRun: false);
            Assert.False(Directory.Exists(old));
            Assert.True(Directory.Exists(live));
            Assert.False(Directory.Exists(newest));
        }
    }
}
