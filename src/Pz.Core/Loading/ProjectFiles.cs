namespace Pz.Core.Loading;

/// <summary>Text that stands in for project files while a project is loaded: an editor's unsaved buffers laid over
/// the project on disk. Keys are full paths inside <see cref="Root"/>; a null value hides the file on disk (deleted in
/// the editor). Built by the host after it has checked every path (relative, inside the project, a project file
/// type); this type trusts its keys.</summary>
public sealed class ProjectFileOverlay
{
    private static readonly StringComparer PathComparer =
        OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

    private readonly Dictionary<string, string?> _files;

    public ProjectFileOverlay(string root, IEnumerable<KeyValuePair<string, string?>> files)
    {
        ArgumentNullException.ThrowIfNull(files);
        Root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(root));
        _files = new Dictionary<string, string?>(PathComparer);
        foreach (var (path, content) in files)
        {
            _files[Path.GetFullPath(path)] = content;
        }
    }

    public string Root { get; }

    public int Count => _files.Count;

    /// <summary>The full path of every file the overlay lists, deleted ones included.</summary>
    public IEnumerable<string> Paths => _files.Keys;

    internal bool TryGet(string path, out string? content) => _files.TryGetValue(Path.GetFullPath(path), out content);

    /// <summary>Overlay files (not deleted) directly in <paramref name="dir"/>, or anywhere under it.</summary>
    internal IEnumerable<string> FilesUnder(string dir, bool recursive)
    {
        var full = Path.TrimEndingDirectorySeparator(Path.GetFullPath(dir));
        foreach (var (path, content) in _files)
        {
            if (content is null)
            {
                continue;
            }

            var parent = Path.GetDirectoryName(path);
            if (parent is null)
            {
                continue;
            }

            if (PathComparer.Equals(parent, full)
                || (recursive && path.StartsWith(full + Path.DirectorySeparatorChar, PathComparer == StringComparer.Ordinal
                    ? StringComparison.Ordinal : StringComparison.OrdinalIgnoreCase)))
            {
                yield return path;
            }
        }
    }

    internal bool HasFilesUnder(string dir) => FilesUnder(dir, recursive: true).Any();
}

/// <summary>Every read of a project file goes through here: the disk, or, inside <see cref="Use"/>, a
/// <see cref="ProjectFileOverlay"/> laid over it. The overlay is scoped to the current async flow, so two analyses
/// of the same project (one with an editor's buffers, one without) never see each other's text. Nothing here
/// writes.</summary>
public static class ProjectFiles
{
    private static readonly AsyncLocal<ProjectFileOverlay?> Current = new();

    /// <summary>Reads go through <paramref name="overlay"/> until the returned scope is disposed. A null overlay is
    /// the disk alone.</summary>
    public static IDisposable Use(ProjectFileOverlay? overlay)
    {
        var previous = Current.Value;
        Current.Value = overlay;
        return new Scope(previous);
    }

    /// <summary>True while an overlay is in effect.</summary>
    public static bool OverlayActive => Current.Value is not null;

    /// <summary>The overlay in effect for the current async flow, or null.</summary>
    public static ProjectFileOverlay? CurrentOverlay => Current.Value;

    public static bool Exists(string path) =>
        Current.Value is { } overlay && overlay.TryGet(path, out var content) ? content is not null : File.Exists(path);

    public static bool DirectoryExists(string path) =>
        Directory.Exists(path) || (Current.Value is { } overlay && overlay.HasFilesUnder(path));

    public static string ReadAllText(string path) =>
        Current.Value is { } overlay && overlay.TryGet(path, out var content)
            ? content ?? throw new FileNotFoundException("the file is deleted in the editor", path)
            : File.ReadAllText(path);

    /// <summary>Files in <paramref name="dir"/> whose name ends with <paramref name="extension"/> (for example
    /// <c>.sql</c>), the disk's minus those the overlay deletes, plus the overlay's own. Ordinal order.</summary>
    public static IReadOnlyList<string> EnumerateFiles(string dir, string extension, SearchOption option)
    {
        var recursive = option == SearchOption.AllDirectories;
        var overlay = Current.Value;
        var found = new SortedSet<string>(StringComparer.Ordinal);
        if (Directory.Exists(dir))
        {
            foreach (var file in Directory.EnumerateFiles(dir, "*" + extension, option))
            {
                // Directory.EnumerateFiles("*.yml") also matches ".ymlx" on some platforms' 8.3 rules; keep exact ends.
                if (!file.EndsWith(extension, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (overlay is not null && overlay.TryGet(file, out var content) && content is null)
                {
                    continue;
                }

                found.Add(file);
            }
        }

        if (overlay is not null)
        {
            foreach (var file in overlay.FilesUnder(dir, recursive))
            {
                if (file.EndsWith(extension, StringComparison.OrdinalIgnoreCase)
                    && !found.Contains(file, FilePathComparer))
                {
                    found.Add(file);
                }
            }
        }

        return [.. found];
    }

    private static readonly StringComparer FilePathComparer =
        OperatingSystem.IsWindows() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

    private sealed class Scope(ProjectFileOverlay? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            Current.Value = previous;
        }
    }
}
