using Pz.Contracts;
using Pz.Connectors.Abstractions;
using System.Runtime.InteropServices;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.Restore;

namespace Pz.Host;

/// <summary>What a restore did: <see cref="Restored"/> is the number of packages in the lock it wrote (0 when every
/// declared connector is builtin and nothing was written).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RestoreOutcome(int Restored);

public sealed partial class PzHost
{
    /// <summary>Resolves the declared non-builtin connector packages against the host feeds, materializes them
    /// under <c>.pz/packages</c> and writes <c>pz.lock.json</c>; an existing lock is honoured unless
    /// <paramref name="update"/>. The lines a restore says arrive as <see cref="HostMessageKind.Summary"/>
    /// (verbatim stdout text, including its <c>note:</c> lines) and <see cref="HostMessageKind.Advisory"/> (a feed
    /// resolver's warning), in order, through <paramref name="onMessage"/> as they happen and in the result. Every
    /// failure is <see cref="HostResult{T}.Errors"/>; cancellation propagates.</summary>
    public async Task<HostResult<RestoreOutcome>> RestoreAsync(
        string projectDir, IReadOnlyList<string>? feeds, bool update, Action<HostMessage>? onMessage,
        CancellationToken ct)
    {
        var messages = new List<HostMessage>();
        void Say(HostMessageKind kind, string text)
        {
            var message = new HostMessage(kind, text);
            messages.Add(message);
            onMessage?.Invoke(message);
        }

        HostResult<RestoreOutcome> Failed(IEnumerable<PzError> errors) =>
            new(null, DiagnosticMapper.From(errors), messages);

        // Restore downloads and installs packages: it reads the saved project only, never unsaved buffers.
        if (ProjectFiles.OverlayActive)
        {
            return Failed([OverlayPosture.Refused("restore")]);
        }

        var env = ProjectSession.SnapshotEnvironment();

        PzProject project;
        try
        {
            project = ProjectLoader.Load(projectDir, env);
        }
        catch (PzValidationException ex)
        {
            return Failed(ex.Errors);
        }

        var builtin = new List<ConnectorRequirement>();
        var nonBuiltin = new List<ConnectorRequirement>();
        foreach (var connector in project.Connectors)
        {
            (BuiltinConnectors.PackageIds.Contains(connector.Package) ? builtin : nonBuiltin).Add(connector);
        }

        foreach (var connector in builtin.OrderBy(c => c.Package, StringComparer.Ordinal))
        {
            // A builtin's version: is accepted (schema-valid) but never
            // consulted — the builtin is whatever ships with this pz build — so say so explicitly rather
            // than implying the declared version was honored.
            Say(HostMessageKind.Summary, $"note: {connector.Package} is builtin in this pz version; declared version ignored");
        }

        if (nonBuiltin.Count == 0)
        {
            Say(HostMessageKind.Summary, "nothing to restore (all declared connectors are builtin)");
            return new HostResult<RestoreOutcome>(new RestoreOutcome(0), [], messages);
        }

        var lockPath = Path.Combine(projectDir, "pz.lock.json");
        var requirements = nonBuiltin
            .Select(c => new ConnectorPackageRef(c.Package, c.Version))
            .ToArray();

        LockFile? pins = null;
        if (!update)
        {
            try
            {
                pins = LockFileWriter.Read(lockPath);
            }
            catch (RestoreException ex)
            {
                return Failed([new PzError(ex.Code, ex.Message, null, null, ex.Hint)]);
            }

            if (pins is not null)
            {
                // The lock can only pin a project it still describes. Every mismatch is reported, then
                // the one next step: this restore never quietly re-resolves around a lock it disagrees with.
                var drift = DriftChecker.VerifyRequirements(requirements, pins);
                if (drift.Count > 0)
                {
                    return Failed(drift.Select(f => new PzError(f.Code, f.Message, null, null, f.Hint)));
                }
            }
        }

        var packagesDir = Path.Combine(projectDir, ".pz", "packages");
        var hostRid = RuntimeInformation.RuntimeIdentifier;

        // A lock honoured for exactly this host, with every package already content-verified in the
        // local cache, needs no feed at all -- so a restore that changes nothing succeeds offline, the
        // common case in CI and in an air-gapped environment. A lock predating per-file hashes, a cache
        // miss, or a lock restored for another RID all fall through to the network path below, which
        // fills in whatever is missing.
        if (pins is not null && string.Equals(pins.Rid, hostRid, StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                if (PackageMaterializer.TryMaterializeFromCache(pins, CacheRoot(), packagesDir, out var offlineHits))
                {
                    LockFileWriter.Write(pins, lockPath);
                    ReportRestored(pins.Packages, offlineHits, packagesDir, Say);
                    Say(HostMessageKind.Summary,
                        $"pz.lock.json pinned {pins.Packages.Count} package(s); run 'pz restore --update' to re-resolve them");
                    Say(HostMessageKind.Summary, $"wrote pz.lock.json ({pins.Packages.Count} packages)");
                    return new HostResult<RestoreOutcome>(new RestoreOutcome(pins.Packages.Count), [], messages);
                }
            }
            catch (RestoreException ex)
            {
                return Failed([new PzError(ex.Code, ex.Message, null, null, ex.Hint)]);
            }
            catch (Exception ex) when (RestoreFailureMapper.IsDiskFailure(ex) &&
                                       RestoreFailureMapper.TryMap(ex, [], packagesDir) is { } mapped)
            {
                return Failed([new PzError(mapped.Code, mapped.Message, null, null, mapped.Hint)]);
            }
        }

        var workDir = Path.Combine(projectDir, ".pz", "tmp", $"restore-{Guid.NewGuid():N}");

        // `pz clean` always sweeps free .pz/tmp workdirs. Holding the
        // lock keeps an in-flight restore's scratch space out of that sweep. Deliberately not a `using`
        // declaration: it must be released BEFORE the workdir cleanup below deletes the directory.
        var workDirLock = Pz.Engine.Execution.RunDirLock.Acquire(workDir);
        try
        {
            var feedList = HostFeeds.Resolve(feeds, env);
            ResolveResult resolved;
            IReadOnlyDictionary<string, bool> hits;
            try
            {
                resolved = await NuGetResolver.ResolveAsync(
                    requirements, feedList, hostRid, workDir, ct,
                    warn: message => Say(HostMessageKind.Advisory, message), pins: pins);

                // Materialization is inside the same arm: it is where the resolver's per-asset choices
                // are acted on, so an asset the lock names but the package does not carry, and two
                // packages colliding on one file name, both surface as coded restore failures.
                hits = PackageMaterializer.Materialize(resolved, CacheRoot(), packagesDir);
            }
            catch (RestoreException ex)
            {
                return Failed([new PzError(ex.Code, ex.Message, null, null, ex.Hint)]);
            }
            catch (Exception ex) when (ex is not OperationCanceledException &&
                                       RestoreFailureMapper.TryMap(ex, feedList, packagesDir) is { } mapped)
            {
                // An unreachable feed, an HTTP 401/403, or a local disk failure under .pz. Never the raw
                // exception -- a feed's own exception text can embed a credential or a SAS token from
                // the feed URL. Anything else is a defect and stays a fatal error.
                return Failed([new PzError(mapped.Code, mapped.Message, null, null, mapped.Hint)]);
            }

            LockFileWriter.Write(resolved.Lock, lockPath);

            ReportRestored(resolved.Lock.Packages, hits, packagesDir, Say);

            if (pins is not null)
            {
                Say(HostMessageKind.Summary,
                    $"pz.lock.json pinned {pins.Packages.Count} package(s); run 'pz restore --update' to re-resolve them");
            }

            Say(HostMessageKind.Summary, $"wrote pz.lock.json ({resolved.Lock.Packages.Count} packages)");
            return new HostResult<RestoreOutcome>(new RestoreOutcome(resolved.Lock.Packages.Count), [], messages);
        }
        finally
        {
            // Released before the delete: on Windows the open .lock handle would block removing the dir.
            workDirLock.Dispose();
            try { Directory.Delete(workDir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    private static void ReportRestored(
        IReadOnlyList<LockedPackage> packages, IReadOnlyDictionary<string, bool> hits, string packagesDir,
        Action<HostMessageKind, string> say)
    {
        foreach (var package in packages.OrderBy(p => p.Id, StringComparer.Ordinal))
        {
            var mode = hits.TryGetValue(package.Id, out var wasHit) && wasHit ? "cache hit" : "downloaded";
            say(HostMessageKind.Summary, $"restored {package.Id} {package.Version} ({mode})");
            if (AmbientIdentityLine(Path.Combine(packagesDir, package.Id, package.Version)) is { } identity)
            {
                say(HostMessageKind.Summary, identity);
            }
        }
    }

    /// <summary>The line that makes a package's declared ambient identity visible at install time, or
    /// null when it declares none this pz forwards. Only known groups are named: the line says what the
    /// package will receive, not what its manifest asks for (an unknown name is warned about at load).
    /// A manifest that is broken or unreadable prints nothing here: the run that loads the package
    /// reports it, and restore has already done its job.</summary>
    public static string? AmbientIdentityLine(string packageDir)
    {
        var groups = PackageManifests.TryReadQuietly(packageDir)?.AmbientIdentity
            .Where(AmbientIdentityGroups.IsKnown)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();
        return groups is { Count: > 0 } ? $"  receives host identity: {string.Join(", ", groups)}" : null;
    }

    /// <summary>PZ_CACHE_DIR is respected here; PackageMaterializer itself always takes cacheRoot as a plain
    /// parameter.</summary>
    private static string CacheRoot() =>
        Environment.GetEnvironmentVariable("PZ_CACHE_DIR") is { Length: > 0 } custom
            ? custom
            : Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".pz", "cache");
}

/// <summary>A restore from a committed lock: <paramref name="LockBytes"/> is the content of a
/// <c>pz.lock.json</c>, <paramref name="Rid"/> the runtime identifier whose native assets are wanted (for example
/// <c>linux-x64</c>), <paramref name="NuGetCacheRoot"/> the content-addressed package cache and
/// <paramref name="PackagesDir"/> where the packages are materialized. <paramref name="Feeds"/> follow
/// <c>pz restore</c>'s precedence: these, else <c>PZ_FEEDS</c>, else nuget.org.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record RestoreFromLockRequest(
    byte[] LockBytes, string Rid, string NuGetCacheRoot, string PackagesDir, IReadOnlyList<string>? Feeds = null);

public sealed partial class PzHost
{
    /// <summary>Materializes the packages a committed lock pins, with no project: the lock's requested packages are
    /// resolved at exactly their locked versions, every package must hash to the sha512 the lock recorded
    /// (<see cref="PzErrorCode.LockedPackageChanged"/> otherwise: the feed's copy changed since the lock was
    /// written), and the result is materialized into <see cref="RestoreFromLockRequest.PackagesDir"/>. Nothing is
    /// written to a lock and no <c>project.yml</c> is read. A malformed lock, or one written by an older pz, is
    /// <see cref="PzErrorCode.LockDrift"/>. <see cref="RestoreOutcome.Restored"/> is the number of packages
    /// materialized. Messages arrive as for <see cref="RestoreAsync"/>; every failure is
    /// <see cref="HostResult{T}.Errors"/>; cancellation propagates.</summary>
    public async Task<HostResult<RestoreOutcome>> RestoreFromLockAsync(
        RestoreFromLockRequest request, Action<HostMessage>? onMessage, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var messages = new List<HostMessage>();
        void Say(HostMessageKind kind, string text)
        {
            var message = new HostMessage(kind, text);
            messages.Add(message);
            onMessage?.Invoke(message);
        }

        HostResult<RestoreOutcome> Failed(string code, string message, string? hint) =>
            new(null, [new Diagnostic(code, message, null, null, hint)], messages);

        var work = Directory.CreateTempSubdirectory("pz-restore-lock-").FullName;
        IReadOnlyList<string> feedList = [];
        try
        {
            var lockPath = Path.Combine(work, "pz.lock.json");
            await File.WriteAllBytesAsync(lockPath, request.LockBytes, ct).ConfigureAwait(false);

            LockFile lockFile;
            try
            {
                lockFile = LockFileWriter.Read(lockPath)!;
            }
            catch (RestoreException ex)
            {
                return Failed(ex.Code, ex.Message, ex.Hint);
            }

            var requirements = lockFile.Packages
                .Where(p => p.Requested)
                .Select(p => new ConnectorPackageRef(p.Id, p.Version))
                .ToArray();

            try
            {
                feedList = HostFeeds.Resolve(request.Feeds, ProjectSession.SnapshotEnvironment());
                var resolved = await NuGetResolver.ResolveAsync(
                    requirements, feedList, request.Rid, Path.Combine(work, "dl"), ct,
                    warn: message => Say(HostMessageKind.Advisory, message), pins: lockFile).ConfigureAwait(false);
                var hits = PackageMaterializer.Materialize(resolved, request.NuGetCacheRoot, request.PackagesDir);
                ReportRestored(resolved.Lock.Packages, hits, request.PackagesDir, Say);
                return new HostResult<RestoreOutcome>(new RestoreOutcome(resolved.Lock.Packages.Count), [], messages);
            }
            catch (RestoreException ex)
            {
                return Failed(ex.Code, ex.Message, ex.Hint);
            }
            catch (Exception ex) when (ex is not OperationCanceledException &&
                                       RestoreFailureMapper.TryMap(ex, feedList, request.PackagesDir) is { })
            {
                var mapped = RestoreFailureMapper.TryMap(ex, feedList, request.PackagesDir)!;
                return Failed(mapped.Code, mapped.Message, mapped.Hint);
            }
        }
        finally
        {
            try { Directory.Delete(work, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
        }
    }
}
