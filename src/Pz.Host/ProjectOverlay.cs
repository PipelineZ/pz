using System.Text;
using System.Text.Json;
using Pz.Core.Loading;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>One file as an editor holds it. <paramref name="Path"/> is project-relative (<c>/</c> or <c>\</c>);
/// <paramref name="Content"/> null means the file is deleted in the editor, so pz reads the project as if it were
/// gone.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record OverlayFile(string Path, string? Content);

/// <summary>Unsaved editor buffers laid over the project on disk: every read of a listed file sees
/// <see cref="OverlayFile.Content"/> instead of the disk, and a file that exists only here is part of the project.
/// pz never writes an overlay anywhere, and a verb that writes (run, retry, test) refuses one (PZ0619).
///
/// The wire form, for <c>pz &lt;verb&gt; --overlay &lt;file|-&gt;</c> and any host that receives one:
/// <c>{"files":[{"path":"pipelines/orders.sql","content":"select ..."},{"path":"pipelines/old.sql","content":null}]}</c>.
///
/// <see cref="Validate"/> refuses, before anything is read: an empty, absolute or drive-qualified path, a <c>..</c> or
/// <c>.</c> segment, any segment starting with <c>.</c> (so nothing under <c>.pz</c> or <c>.git</c>), a control
/// character, an extension other than <c>.yml</c>, <c>.yaml</c>, <c>.sql</c> and <c>.md</c>, a path listed twice
/// (case-insensitively), more than <see cref="MaxFiles"/> files, a file over <see cref="MaxFileBytes"/> or a total
/// over <see cref="MaxTotalBytes"/> (UTF-8).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ProjectOverlay(IReadOnlyList<OverlayFile> Files)
{
    public const int MaxFiles = 1000;
    public const int MaxFileBytes = 1024 * 1024;
    public const long MaxTotalBytes = 16L * 1024 * 1024;

    private static readonly string[] Extensions = [".yml", ".yaml", ".sql", ".md"];

    /// <summary>Parses the wire form. Malformed JSON or a wrong shape is a PZ0619 error; the paths are checked by
    /// <see cref="Validate"/>, which every host operation runs again.</summary>
    public static HostResult<ProjectOverlay> Parse(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        try
        {
            using var doc = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = 8 });
            if (doc.RootElement.ValueKind != JsonValueKind.Object
                || !doc.RootElement.TryGetProperty("files", out var files) || files.ValueKind != JsonValueKind.Array)
            {
                return Refused("the overlay must be a JSON object with a \"files\" array");
            }

            var list = new List<OverlayFile>();
            foreach (var entry in files.EnumerateArray())
            {
                if (entry.ValueKind != JsonValueKind.Object
                    || !entry.TryGetProperty("path", out var path) || path.ValueKind != JsonValueKind.String)
                {
                    return Refused("every overlay entry needs a string \"path\"");
                }

                string? content = null;
                if (entry.TryGetProperty("content", out var text))
                {
                    if (text.ValueKind == JsonValueKind.String)
                    {
                        content = text.GetString();
                    }
                    else if (text.ValueKind != JsonValueKind.Null)
                    {
                        return Refused($"overlay entry '{path.GetString()}': \"content\" must be a string, or null for a deleted file");
                    }
                }
                else
                {
                    return Refused($"overlay entry '{path.GetString()}' has no \"content\" (use null for a deleted file)");
                }

                list.Add(new OverlayFile(path.GetString()!, content));
                if (list.Count > MaxFiles)
                {
                    return Refused($"the overlay lists more than {MaxFiles} files");
                }
            }

            var overlay = new ProjectOverlay(list);
            return overlay.Validate() is { } error
                ? new HostResult<ProjectOverlay>(null, [DiagnosticMapper.From(error)], [])
                : new HostResult<ProjectOverlay>(overlay, [], []);
        }
        catch (JsonException ex)
        {
            return Refused($"the overlay is not valid JSON ({ex.Message})");
        }
    }

    /// <summary>The first problem with this overlay, or null when every entry is safe to lay over a project.</summary>
    public PzError? Validate()
    {
        if (Files is null)
        {
            return Error("the overlay has no file list");
        }

        if (Files.Count > MaxFiles)
        {
            return Error($"the overlay lists {Files.Count} files; at most {MaxFiles} are accepted");
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        long total = 0;
        foreach (var file in Files)
        {
            if (file is null)
            {
                return Error("the overlay lists an empty entry");
            }

            if (Normalize(file.Path) is not { } normalized)
            {
                return Error($"overlay path '{Shown(file.Path)}' must be a project-relative path of a project file " +
                    "(no absolute path, no '..', no hidden directory such as .pz or .git, a .yml, .yaml, .sql or .md file)");
            }

            if (!seen.Add(normalized))
            {
                return Error($"overlay path '{normalized}' is listed more than once");
            }

            var bytes = file.Content is null ? 0 : Encoding.UTF8.GetByteCount(file.Content);
            if (bytes > MaxFileBytes)
            {
                return Error($"overlay file '{normalized}' is {bytes} bytes; at most {MaxFileBytes} are accepted");
            }

            total += bytes;
            if (total > MaxTotalBytes)
            {
                return Error($"the overlay is over {MaxTotalBytes} bytes in total");
            }
        }

        return null;
    }

    /// <summary>The project-relative path with <c>/</c> separators, or null when it is not one pz accepts.</summary>
    internal static string? Normalize(string? path)
    {
        if (string.IsNullOrEmpty(path) || path.Length > 1024)
        {
            return null;
        }

        foreach (var c in path)
        {
            if (char.IsControl(c))
            {
                return null;
            }
        }

        var forward = path.Replace('\\', '/');
        if (forward.StartsWith('/') || System.IO.Path.IsPathRooted(path) || (forward.Length >= 2 && forward[1] == ':'))
        {
            return null;
        }

        var segments = forward.Split('/');
        foreach (var segment in segments)
        {
            // Empty ("a//b"), "." and ".." segments and every hidden name (".pz", ".git", ".env") are refused, so
            // the overlay can never stand in for pz's own state or reach outside the project.
            if (segment.Length == 0 || segment.StartsWith('.') || segment.Contains(':', StringComparison.Ordinal)
                || segment.EndsWith(' ') || segment.EndsWith('.'))
            {
                return null;
            }
        }

        var extension = System.IO.Path.GetExtension(forward);
        return Extensions.Contains(extension, StringComparer.OrdinalIgnoreCase) ? forward : null;
    }

    /// <summary>The overlay keyed by full path under <paramref name="projectDir"/>, after checking each one stays inside
    /// it. Call after <see cref="Validate"/> returned null.</summary>
    internal ProjectFileOverlay Resolve(string projectDir)
    {
        var root = System.IO.Path.TrimEndingDirectorySeparator(System.IO.Path.GetFullPath(projectDir));
        var entries = new List<KeyValuePair<string, string?>>();
        foreach (var file in Files)
        {
            var relative = Normalize(file.Path)
                ?? throw new InvalidOperationException("overlay not validated");
            var full = System.IO.Path.GetFullPath(System.IO.Path.Combine(root, relative));
            if (!full.StartsWith(root + System.IO.Path.DirectorySeparatorChar, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("overlay path escapes the project");
            }

            entries.Add(new(full, file.Content));
        }

        return new ProjectFileOverlay(root, entries);
    }

    /// <summary>Lays the overlay over <paramref name="projectDir"/> for the current async flow until the returned scope
    /// is disposed: every pz call made inside it (load, compile, analysis, a diagnostic's code frame) reads the
    /// overlay, and a session opened inside it is an overlay session (it refuses to run or write). Throws
    /// <see cref="PzValidationException"/> (PZ0619) when the overlay does not validate.</summary>
    public IDisposable Enter(string projectDir)
    {
        var (scope, error) = Apply(this, projectDir);
        return error is not null ? throw new PzValidationException([error]) : scope!;
    }

    /// <summary>The overlay in effect for the current async flow until disposed; a null or empty overlay is the
    /// disk alone. Returns the PZ0619 error instead when it does not validate.</summary>
    internal static (IDisposable? Scope, PzError? Error) Apply(ProjectOverlay? overlay, string projectDir)
    {
        if (overlay is null)
        {
            return (null, null);
        }

        if (overlay.Validate() is { } error)
        {
            return (null, error);
        }

        return (ProjectFiles.Use(overlay.Resolve(projectDir)), null);
    }

    private static string Shown(string? path) =>
        path is null ? "" : new string([.. path.Take(120).Select(c => char.IsControl(c) ? '?' : c)]);

    private static PzError Error(string message) => new(PzErrorCode.OverlayRefused, message, null, null,
        "send project-relative paths of .yml, .yaml, .sql or .md files inside the project");

    private static HostResult<ProjectOverlay> Refused(string message) =>
        new(null, [DiagnosticMapper.From(Error(message))], []);
}
