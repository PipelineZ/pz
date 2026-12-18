using Pz.Core.Dag;
using Pz.Core.Model;

namespace Pz.Core.Validation;

/// <summary>The project's <c>.pz</c> directory holds run state, the sandbox and the approvals a person recorded; no
/// authored source or sink location may resolve into it, for any actor. It is checked on the compiled DAG, i.e. before
/// any run-time transform: the sandbox's own redirected sink under <c>.pz/sandbox/</c> is created after compilation, so
/// it is exempt by construction and never by a path string. Locations are resolved lexically
/// (<see cref="Path.GetFullPath(string)"/>, <c>..</c> folded, case-insensitive on Windows and macOS); a symlink is not
/// followed.</summary>
public static class ProtectedPaths
{
    private static readonly string[] LocationKeys = ["path", "root", "base_dir", "data_path"];

    /// <summary>PZ0629 for every source dataset and sink output of the DAG whose local location is inside
    /// <paramref name="projectDir"/>/.pz.</summary>
    public static IReadOnlyList<PzError> FindInsideProjectState(CompiledDag dag, string projectDir)
    {
        var errors = new List<PzError>();
        foreach (var node in dag.Nodes)
        {
            switch (node.Definition)
            {
                case SourceDatasetDef source when IsLocal(source.Source.Connector):
                    Check(source.Source, source.Dataset.Name, source.Dataset.Options, $"source '{source.Source.Name}.{source.Dataset.Name}'", projectDir, errors);
                    break;
                case SinkOutputDef sink when IsLocal(sink.Sink.Connector):
                    Check(sink.Sink, sink.Output.Name, sink.Output.Options, $"sink '{sink.Sink.Name}.{sink.Output.Name}'", projectDir, errors);
                    break;
            }
        }

        return errors;
    }

    private static bool IsLocal(string connector) => connector is "localfiles" or "sqlite" or "duckdb" or "ducklake" or "iceberg";

    private static void Check(
        ConnectionDef connection, string entity, IReadOnlyDictionary<string, object?> options, string subject,
        string projectDir, List<PzError> errors)
    {
        var root = Text(connection.Connection, "root") ?? Text(options, "root");
        var candidates = new List<string>();
        foreach (var bag in new[] { connection.Connection, options })
        {
            foreach (var key in LocationKeys)
            {
                if (Text(bag, key) is { } value && !value.Contains("://", StringComparison.Ordinal))
                {
                    candidates.Add(value);
                    if (root is not null && key == "path")
                    {
                        candidates.Add(Path.Combine(root, value));
                    }
                }
            }
        }

        // localfiles with no path: reads <root>/<entity>.<format>, writes <root>/<entity>/.
        if (Text(options, "path") is null && connection.Connector is "localfiles" or "iceberg")
        {
            candidates.Add(Path.Combine(root ?? string.Empty, entity));
        }

        foreach (var candidate in candidates)
        {
            if (Inside(projectDir, candidate))
            {
                errors.Add(new PzError(PzErrorCode.LocationInsideProjectState,
                    $"{subject}: the location '{candidate}' resolves inside the project's .pz directory, which holds run state, " +
                    "sandboxes and recorded approvals",
                    connection.FilePath, null,
                    "point the location somewhere else in the project (a sibling like .pzdata/ is fine)"));
                return;
            }
        }
    }

    private static string? Text(IReadOnlyDictionary<string, object?> bag, string key) =>
        bag.TryGetValue(key, out var raw) && raw is string { Length: > 0 } text ? text : null;

    /// <summary>True when <paramref name="value"/>, resolved against the project directory, equals or is under
    /// <c>&lt;project&gt;/.pz</c>.</summary>
    internal static bool Inside(string projectDir, string value)
    {
        try
        {
            var comparison = OperatingSystem.IsWindows() || OperatingSystem.IsMacOS()
                ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
            var root = Path.GetFullPath(projectDir).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var pz = root + Path.DirectorySeparatorChar + ".pz";
            var resolved = Path.GetFullPath(Path.Combine(root, value))
                .TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            return string.Equals(resolved, pz, comparison) ||
                resolved.StartsWith(pz + Path.DirectorySeparatorChar, comparison);
        }
        catch (Exception ex) when (ex is ArgumentException or PathTooLongException or NotSupportedException)
        {
            return false;
        }
    }
}
