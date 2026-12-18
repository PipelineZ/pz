using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Mcp.Handlers;

/// <summary>Under `pz mcp`, a localfiles `path:`/`root:`/`base_dir:` that resolves outside the project
/// directory is refused with PZ0606,
/// matching the posture <see cref="Pz.Core.Validation.PzErrorCode.McpMutationTarget"/> already takes
/// for `../` in mutation targets — the agent surface operates only on files inside the project. The
/// plain CLI stays paths-are-trusted (your config, your files); the guard runs only in this
/// assembly, at <see cref="ProjectPhases"/>'s shared load seam (so verify/execute/introspect tools
/// all refuse uniformly on an escaping EXISTING config) and in <see cref="AuthoringTools"/>' mutation
/// pipeline (so an escaping PROPOSED block is refused before anything is written). Containment is
/// lexical (<see cref="Path.GetFullPath(string)"/>), the right bar for steering an agent — it is not
/// a symlink-proof security boundary, and does not try to be one.</summary>
public static class PathGuard
{
    private static readonly string[] PathKeys = ["path", "root", "base_dir", "data_path"];

    /// <summary>Case sensitivity for the containment check in <see cref="Escapes"/>:
    /// <see cref="StringComparison.OrdinalIgnoreCase"/> on the platforms whose default filesystem is
    /// case-insensitive (Windows' NTFS, macOS's default APFS/HFS+), plain
    /// <see cref="StringComparison.Ordinal"/> everywhere else (Linux's ext4 and most Linux filesystems
    /// are case-sensitive). On a case-insensitive filesystem an Ordinal compare would call a value
    /// "outside the project" merely because its resolved casing differs from <c>projectDir</c>'s, though
    /// the two name the same directory on disk. Going case-insensitive unconditionally would instead be a security regression on a
    /// case-sensitive filesystem: a sibling <c>Project2</c> vs <c>project2</c> really are two different
    /// directories there, and Ordinal is what tells them apart. On a genuinely case-insensitive
    /// filesystem that ambiguity cannot arise -- the OS will not let both siblings exist -- so
    /// OrdinalIgnoreCase there introduces no new risk.</summary>
    private static readonly StringComparison PathComparison =
        OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;

    /// <summary>The connectors whose config carries project-relative file paths — the ones this guard
    /// walks. sqlite and duckdb count too: their connection `path:` is a database file exactly like a
    /// localfiles root. ducklake carries two path-shaped keys — `path:` (the catalog file, file-backed
    /// catalogs only) and `data_path:` (the lake's data directory, every catalog) — and ONLY
    /// `data_path:` may instead name an object store (a URL), which <see cref="Check"/> skips for
    /// that key alone: every other path-shaped key (including ducklake's own `path:`) is checked
    /// regardless of what it contains, so a value like `file://../../x` cannot bypass PZ0606 by
    /// merely looking like a URL. iceberg's one path-shaped key, `root:` (the `files` catalog's
    /// table-directory root), may likewise name an object store and gets the same URL skip — for
    /// that connector alone, since a localfiles `root:` is never a URL.</summary>
    internal static bool IsPathScoped(string? connector) => connector is "localfiles" or "sqlite" or "duckdb" or "ducklake" or "iceberg";

    private static bool MayNameObjectStore(string connector, string key) =>
        key == "data_path" || (connector == "iceberg" && key == "root");

    /// <summary>Every path-scoped connector's path-shaped value in the loaded project that resolves
    /// outside <paramref name="projectDir"/> — connection blocks, entity reads, and entity writes.</summary>
    public static IReadOnlyList<PzError> FindEscapes(PzProject project, string projectDir)
    {
        var errors = new List<PzError>();
        foreach (var connection in project.Connections)
        {
            if (!IsPathScoped(connection.Connector))
            {
                continue;
            }

            Check(connection.Connection, connection.Connector, $"connection '{connection.Name}'",
                connection.FilePath, errors, projectDir);
            foreach (var dataset in connection.Datasets)
            {
                Check(dataset.Options, connection.Connector, $"'{connection.Name}.{dataset.Name}'",
                    connection.FilePath, errors, projectDir);
            }

            foreach (var output in connection.Outputs)
            {
                Check(output.Options, connection.Connector, $"output '{connection.Name}.{output.Name}'",
                    connection.FilePath, errors, projectDir);
            }
        }

        return errors;
    }

    /// <summary>The same guard over what will actually execute: every source dataset and sink output of the
    /// compiled DAG. A pipeline's own <c>source()</c>/<c>sink()</c> options, and anything a <c>vars</c> override
    /// feeds into them, exist only after compilation, so the project-level walk above cannot see them.</summary>
    public static IReadOnlyList<PzError> FindEscapes(Pz.Core.Dag.CompiledDag dag, string projectDir)
    {
        var errors = new List<PzError>();
        foreach (var node in dag.Nodes)
        {
            switch (node.Definition)
            {
                case Pz.Core.Dag.SourceDatasetDef source when IsPathScoped(source.Source.Connector):
                    Check(source.Dataset.Options, source.Source.Connector,
                        $"'{source.Source.Name}.{source.Dataset.Name}'", source.Source.FilePath, errors, projectDir);
                    break;
                case Pz.Core.Dag.SinkOutputDef sink when IsPathScoped(sink.Sink.Connector):
                    Check(sink.Output.Options, sink.Sink.Connector,
                        $"output '{sink.Sink.Name}.{sink.Output.Name}'", sink.Sink.FilePath, errors, projectDir);
                    break;
            }
        }

        return errors;
    }

    /// <summary>Same guard over a PROPOSED entity block, before it is written — the authoring twin of
    /// <see cref="CredentialGuard.FindLiteralCredentials(Dictionary{string, object?})"/>.</summary>
    public static IReadOnlyList<PzError> FindEscapes(string connector, string connection, string entity,
        IReadOnlyDictionary<string, object?>? read, IReadOnlyDictionary<string, object?>? write,
        string projectDir)
    {
        var errors = new List<PzError>();
        if (read is not null)
        {
            Check(read, connector, $"proposed read for '{connection}.{entity}'", "connections.yml", errors, projectDir);
        }

        if (write is not null)
        {
            Check(write, connector, $"proposed write for '{connection}.{entity}'", "connections.yml", errors, projectDir);
        }

        return errors;
    }

    /// <summary>Same guard over a PROPOSED connection block (its `root:`/`base_dir:`/`path:`).</summary>
    public static IReadOnlyList<PzError> FindEscapes(string connector, string connection,
        IReadOnlyDictionary<string, object?> block, string projectDir)
    {
        var errors = new List<PzError>();
        Check(block, connector, $"proposed connection '{connection}'", "connections.yml", errors, projectDir);
        return errors;
    }

    private static void Check(IReadOnlyDictionary<string, object?> options, string connector, string subject,
        string file, List<PzError> errors, string projectDir)
    {
        foreach (var key in PathKeys)
        {
            if (!options.TryGetValue(key, out var raw) || raw is not string value)
            {
                continue;
            }

            if (MayNameObjectStore(connector, key) && value.Contains("://", StringComparison.Ordinal))
            {
                continue; // only data_path and iceberg's root may name an object store; ducklake's own path: never does
            }

            if (Escapes(projectDir, value, PathComparison))
            {
                errors.Add(new PzError(PzErrorCode.McpPathEscapesProject,
                    $"{subject}: {connector} {key} '{value}' resolves outside the project directory or inside its .pz state directory",
                    file, null,
                    "pz mcp only operates on files inside the project; use a path under the project " +
                    "root, or run the pz CLI directly if reading outside the project is intended"));
            }
        }
    }

    /// <summary>Takes <paramref name="comparison"/> explicitly rather than reading
    /// <see cref="PathComparison"/>, so both branches are testable on any OS.</summary>
    internal static bool Escapes(string projectDir, string value, StringComparison comparison)
    {
        try
        {
            var root = Path.GetFullPath(projectDir);
            var resolved = Path.GetFullPath(Path.Combine(root, value));
            var rootWithSeparator = root.EndsWith(Path.DirectorySeparatorChar)
                ? root
                : root + Path.DirectorySeparatorChar;
            if (!string.Equals(resolved, root, comparison) && !resolved.StartsWith(rootWithSeparator, comparison))
            {
                return true;
            }

            // .pz holds run state and the approvals a person recorded with `pz approve`; an agent-authored path may
            // not point a connector at it.
            var pz = rootWithSeparator + ".pz";
            return string.Equals(resolved, pz, comparison) ||
                resolved.StartsWith(pz + Path.DirectorySeparatorChar, comparison);
        }
        catch (Exception ex) when (ex is ArgumentException or PathTooLongException or NotSupportedException)
        {
            return false; // unresolvable is not this guard's finding — the connector will refuse it itself
        }
    }
}
