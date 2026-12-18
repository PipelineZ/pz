using Pz.Core.Dag;
using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>The last line of defence of a sandbox run: a sink write may only reach the first-party <c>duckdb</c>
/// connector pointed at a file under the sandbox root. The run redirects every sink before the registry and the
/// planner exist, so this never fires for a correct run; it exists so that a future code path which skips the
/// redirect fails loudly before any real connector is opened.</summary>
public sealed class SandboxSinkGuard(string sandboxRoot)
{
    /// <summary>The connector every redirected sink uses.</summary>
    public const string SinkConnector = "duckdb";

    private readonly string _root = Path.GetFullPath(sandboxRoot).TrimEnd(Path.DirectorySeparatorChar) +
        Path.DirectorySeparatorChar;

    /// <summary>The error to fail the node with, or null when the sink is the sandbox's.</summary>
    public PzError? Check(SinkOutputDef def)
    {
        if (string.Equals(def.Sink.Connector, SinkConnector, StringComparison.Ordinal) &&
            def.Sink.Connection.TryGetValue("path", out var path) && path is string file &&
            Path.IsPathRooted(file) &&
            Path.GetFullPath(file).StartsWith(_root, StringComparison.Ordinal))
        {
            return null;
        }

        return new PzError(PzErrorCode.SandboxEscape,
            $"sandbox run: output '{def.Output.Name}' on sink '{def.Sink.Name}' was not redirected to the sandbox " +
            "database; the write was refused before any connector was opened",
            def.Sink.FilePath, null,
            "this is a pz defect: nothing real was written; report it with the run id");
    }
}
