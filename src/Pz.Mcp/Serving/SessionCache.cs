using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using Pz.Host;

namespace Pz.Mcp.Serving;

/// <summary>The warm part of a long-lived `pz serve`: the opened <see cref="ProjectSession"/> of a project directory
/// and its compiled DAG, kept between tool calls. The key is a content hash of every file that can change what the
/// project compiles to (YAML, SQL, the lock file), recomputed on each call rather than watched: a changed hash drops
/// the entry, so a call after an edit never sees a stale DAG, and a hash that is unchanged proves the same inputs.
/// Only calls with no per-call inputs (no <c>vars</c>) use it; a run opens its own session, because its message
/// callback is the run's. Environment variables and the policy environment are fixed for the process lifetime.</summary>
internal sealed class SessionCache
{
    private static readonly string[] SkippedDirectories = [".pz", ".git", "node_modules", "bin", "obj"];

    private sealed record Entry(string Hash, ProjectSession Session);

    private readonly Lock _gate = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly ConditionalWeakTable<ProjectSession, Dictionary<bool, object>> _compiled = [];

    /// <summary>Opens counted since creation: a hit reused a session, a miss opened one.</summary>
    public int Hits { get; private set; }

    public int Misses { get; private set; }

    public ProjectSession GetOrOpen(string projectDir, Func<ProjectSession> open)
    {
        var key = Path.GetFullPath(projectDir);
        var hash = HashInputs(key);
        lock (_gate)
        {
            if (_entries.TryGetValue(key, out var entry) && entry.Hash == hash)
            {
                Hits++;
                return entry.Session;
            }
        }

        // Open outside the lock: loading can be slow and must not stall calls for another project.
        var session = open();
        lock (_gate)
        {
            Misses++;
            _entries[key] = new Entry(hash, session);
        }

        return session;
    }

    /// <summary>The compile result of <paramref name="session"/> for <paramref name="anchor"/>, computed once per
    /// session (and so once per hash).</summary>
    public T GetOrCompile<T>(ProjectSession session, bool anchor, Func<T> compile) where T : notnull
    {
        lock (_gate)
        {
            var perSession = _compiled.GetOrCreateValue(session);
            if (perSession.TryGetValue(anchor, out var cached)) { return (T)cached; }
            var value = compile();
            perSession[anchor] = value;
            return value;
        }
    }

    /// <summary>SHA-256 over the relative path and bytes of every project input, in path order.</summary>
    internal static string HashInputs(string projectDir)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        foreach (var file in Inputs(projectDir).Order(StringComparer.Ordinal))
        {
            hash.AppendData(System.Text.Encoding.UTF8.GetBytes(Path.GetRelativePath(projectDir, file) + '\0'));
            try
            {
                hash.AppendData(File.ReadAllBytes(file));
            }
            catch (IOException)
            {
                hash.AppendData("unreadable"u8); // a file mid-write hashes differently from its finished self
            }
        }

        return Convert.ToHexString(hash.GetHashAndReset());
    }

    private static IEnumerable<string> Inputs(string directory)
    {
        if (!Directory.Exists(directory)) { yield break; }
        foreach (var file in Directory.EnumerateFiles(directory))
        {
            var name = Path.GetFileName(file);
            var extension = Path.GetExtension(name);
            if (extension is ".yml" or ".yaml" or ".sql" || name == "pz.lock.json") { yield return file; }
        }

        foreach (var sub in Directory.EnumerateDirectories(directory))
        {
            if (SkippedDirectories.Contains(Path.GetFileName(sub), StringComparer.Ordinal)) { continue; }
            foreach (var file in Inputs(sub)) { yield return file; }
        }
    }
}
