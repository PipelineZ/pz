namespace Pz.Engine.Execution;

/// <summary>Where one run's files live: <c>.pz/&lt;Root&gt;/&lt;RunId&gt;</c>. <see cref="Root"/> is <c>runs</c> for a
/// real run and <see cref="SandboxRoot"/> for a sandbox run, so a sandbox is never listed, retried, swept or probed
/// as a real run.</summary>
public sealed record RunPaths(string ProjectDir, string RunId, string Root = RunPaths.RunsRoot)
{
    public const string RunsRoot = "runs";
    public const string SandboxRoot = "sandbox";

    public string RunDir => Path.Combine(ProjectDir, ".pz", Root, RunId);
    public string StagingDbPath => Path.Combine(RunDir, "staging.duckdb");
    public string RunResultsPath => Path.Combine(RunDir, "run_results.json");
}
