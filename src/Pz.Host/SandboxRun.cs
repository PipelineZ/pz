using System.Text;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.Engine.Execution;

namespace Pz.Host;

/// <summary>What a sandbox run does to the DAG before anything else exists: every sink output is retargeted to the
/// first-party <c>duckdb</c> connector pointed at one database file under the run's own directory. The transform is
/// pure and runs before the connector registry, the planner and the orchestrator are built, so a real sink
/// connector's open, write, native-copy and spool paths are unreachable by construction, with no flag consulted
/// inside the executor; <see cref="SandboxSinkGuard"/> backs it up.</summary>
internal static class SandboxRun
{
    /// <summary>The one connection every redirected sink shares. A DuckDB file can be attached once per session, so
    /// the sinks must share the attach alias, and the name must not be one a project's own duckdb connection could
    /// carry.</summary>
    internal const string ConnectionName = "pz_sandbox";

    internal const string DatabaseFile = "sandbox.duckdb";

    internal const string ReportFile = "change_report.json";

    internal static string DatabasePath(string runDir) => Path.Combine(runDir, DatabaseFile);

    /// <summary>The table a sink output lands in: flat and collision-free across sinks, since the output's own name
    /// may carry a schema.</summary>
    internal static string TableName(SinkOutputDef def) => Sanitize(def.Sink.Name) + "__" + Sanitize(def.Output.Name);

    internal static CompiledDag Redirect(CompiledDag dag, string runDir)
    {
        var database = Path.GetFullPath(DatabasePath(runDir));
        var connection = new Dictionary<string, object?> { ["path"] = database };
        return dag with
        {
            Nodes = [.. dag.Nodes.Select(n => n.Definition is SinkOutputDef def
                ? n with { Definition = RedirectOne(def, connection) }
                : n)],
        };
    }

    private static SinkOutputDef RedirectOne(SinkOutputDef def, IReadOnlyDictionary<string, object?> connection) =>
        // Everything of the real connection is dropped on purpose (config, retry, rate limit, concurrency): the
        // sandbox sink needs none of it, and none of it may reach a connector. The output keeps its strategy, keys,
        // duplicates policy and order, so the declared write semantics are what the sandbox exercises; its
        // connector-specific options and its cdc delete routing are dropped, since a snapshot read has no deletes.
        new(new ConnectionDef(ConnectionName, SandboxSinkGuard.SinkConnector, connection, [], def.Sink.FilePath),
            def.Output with { Name = TableName(def), Options = new Dictionary<string, object?>(), OnDelete = null },
            def.IsInlineBound);

    private static string Sanitize(string name)
    {
        var sb = new StringBuilder(name.Length);
        foreach (var c in name)
        {
            sb.Append(char.IsAsciiLetterOrDigit(c) || c == '_' ? c : '_');
        }

        return sb.ToString();
    }
}
