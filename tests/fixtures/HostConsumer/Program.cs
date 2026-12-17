using System.Text.RegularExpressions;
using Pz.Contracts;
using Pz.Host;

// args[0]: a copy of templates/sample. Opens it through the Pz.Host package, compiles, plans and runs it
// offline, then reads the run's run_results.json back through Pz.Contracts. Exit 0 only if every step held.
if (args.Length != 1)
{
    Console.Error.WriteLine("usage: HostConsumer <project-dir>");
    return 2;
}

var dir = args[0];
var host = new PzHost();

static int Fail(string what)
{
    Console.Error.WriteLine("FAIL: " + what);
    return 1;
}

var analyzed = host.Analyze(dir);
if (!analyzed.Ok || analyzed.Value is null) return Fail("Analyze: " + string.Join("; ", analyzed.Errors));
var manifest = analyzed.Value;
if (manifest.Nodes.Count == 0) return Fail("Analyze returned no nodes");
foreach (var connection in manifest.Connections ?? [])
{
    foreach (var key in connection.Settings.Keys)
    {
        if (Regex.IsMatch(key, "password|secret|token|credential", RegexOptions.IgnoreCase))
            return Fail($"Analyze leaked a secret-looking setting '{key}' on connection '{connection.Name}'");
    }
}

var opened = host.Open(dir);
if (!opened.Ok || opened.Value is null) return Fail("Open: " + string.Join("; ", opened.Errors));
await using var session = opened.Value;

var compiled = session.Compile(new CompileOptions(Anchor: true));
if (!compiled.Ok) return Fail("Compile: " + string.Join("; ", compiled.Errors));

var plan = await session.PlanAsync(new PlanOptions(All: true), CancellationToken.None);
if (!plan.Ok || plan.Value is null || plan.Value.Rows.Count == 0) return Fail("Plan: " + string.Join("; ", plan.Errors));

var run = await session.RunAsync(new RunRequest { All = true }, observer: null, CancellationToken.None);
if (!run.Ok || run.Value is null) return Fail("Run: " + string.Join("; ", run.Errors));
if (run.Value.Exit != RunExit.Succeeded || run.Value.RunId is null) return Fail($"Run exit {run.Value.Exit}");

var path = Path.Combine(dir, ".pz", "runs", run.Value.RunId, "run_results.json");
if (!File.Exists(path)) return Fail("no run_results.json at " + path);
var results = RunResultsJson.Read(File.ReadAllText(path));
if (results.Status != "success") return Fail("run_results status " + results.Status);
if (results.Nodes.Count != run.Value.Nodes.Count || results.Nodes.Count == 0)
    return Fail($"run_results has {results.Nodes.Count} nodes, the run reported {run.Value.Nodes.Count}");
var bad = results.Nodes.FirstOrDefault(n => n.Status != "success");
if (bad is not null) return Fail($"node {bad.Name} is {bad.Status}");

Console.WriteLine($"ok: {manifest.Nodes.Count} manifest nodes, {results.Nodes.Count} nodes ran, run {results.RunId} success");
return 0;
