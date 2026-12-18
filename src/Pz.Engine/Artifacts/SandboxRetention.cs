using Pz.Engine.Execution;

namespace Pz.Engine.Artifacts;

/// <summary>What a sweep of <c>.pz/sandbox/</c> did: the run directories it removed (or would remove, in a dry
/// run), the live ones it left alone, the bytes freed and the directories it could not delete.</summary>
public sealed record SandboxSweep(
    IReadOnlyList<string> Removed, IReadOnlyList<string> Live, long BytesFreed, IReadOnlyList<string> Failed);

/// <summary>Retention of sandbox runs, kept apart from the project's own run retention: a sandbox never counts as
/// a run, and its directories hold a staging database and a sandbox database that nothing needs afterwards but
/// the report. The newest <see cref="KeepLast"/> are kept; a directory a live process holds the
/// <see cref="RunDirLock"/> of is never touched.</summary>
public static class SandboxRetention
{
    public const int KeepLast = 5;

    /// <summary>Removes every sandbox run directory but the newest <paramref name="keep"/> (run ids sort by time).
    /// A missing <c>.pz/sandbox</c> is an empty sweep.</summary>
    public static SandboxSweep Sweep(string projectDir, int keep, bool dryRun)
    {
        var root = Path.Combine(projectDir, ".pz", RunPaths.SandboxRoot);
        if (!Directory.Exists(root))
        {
            return new SandboxSweep([], [], 0, []);
        }

        var removed = new List<string>();
        var live = new List<string>();
        var failed = new List<string>();
        long freed = 0;
        var newestFirst = Directory.GetDirectories(root)
            .OrderByDescending(d => Path.GetFileName(d), StringComparer.Ordinal)
            .ToList();
        foreach (var dir in newestFirst.Skip(Math.Max(0, keep)))
        {
            var name = Path.GetFileName(dir);
            if (!RunDirLock.IsFree(dir))
            {
                live.Add(name);
                continue;
            }

            var size = DirectorySize(dir);
            if (dryRun)
            {
                removed.Add(name);
                freed += size;
                continue;
            }

            try
            {
                Directory.Delete(dir, recursive: true);
                removed.Add(name);
                freed += size;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                failed.Add(name);
            }
        }

        return new SandboxSweep(removed, live, freed, failed);
    }

    private static long DirectorySize(string dir)
    {
        try
        {
            return new DirectoryInfo(dir).EnumerateFiles("*", SearchOption.AllDirectories).Sum(f => f.Length);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return 0;
        }
    }
}
