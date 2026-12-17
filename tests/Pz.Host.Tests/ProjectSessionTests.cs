using System.Text.Json;
using Pz.Core.Validation;
using Pz.PackageManagement.Restore;

namespace Pz.Host.Tests;

// Console.Out/Error are process-global; the tests that swap them cannot overlap with anything else that writes.
[Collection("console-serialized")]
public sealed class ProjectSessionTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-session-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Project(string connections, params (string File, string Content)[] pipelines)
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        Directory.CreateDirectory(Path.Combine(_work, "data"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: host_test\nversion: \"1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "data", "a.csv"), "id\n1\n");
        File.WriteAllText(Path.Combine(_work, "data", "b.csv"), "id\n1\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"), connections);
        foreach (var (file, content) in pipelines)
        {
            var path = Path.Combine(_work, "pipelines", file);
            Directory.CreateDirectory(Path.GetDirectoryName(path)!);
            File.WriteAllText(path, content);
        }

        return _work;
    }

    private static ProjectSession Open(string dir, OpenOptions? options = null)
    {
        var opened = new PzHost().Open(dir, options);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        return opened.Value!;
    }

    private const string Raw =
        "raw:\n  connector: localfiles\n  entities:\n" +
        "    a:\n      read: { path: data/a.csv, format: csv, columns: { id: bigint } }\n" +
        "    b:\n      read: { path: data/b.csv, format: csv }\n" +
        "    c:\n      read: { path: data/a.csv, format: csv, columns: { id: bigint } }\n";

    [Fact]
    public async Task Open_and_Compile_on_the_sample_give_the_manifest_nodes()
    {
        var sample = Path.Combine(_work, "sample");
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), sample);

        await using var session = Open(sample);
        var compiled = session.Compile();
        Assert.True(compiled.Ok);
        Assert.Same(compiled.Value!.Dag, session.Compile().Value!.Dag);

        var nodes = compiled.Value.Dag.Nodes;
        session.WriteManifest(compiled.Value, nodes);
        using var manifest = JsonDocument.Parse(File.ReadAllText(Path.Combine(sample, ".pz", "target", "manifest.json")));
        var written = manifest.RootElement.GetProperty("nodes").EnumerateArray()
            .Select(n => n.GetProperty("name").GetString()).Order(StringComparer.Ordinal).ToList();
        Assert.Equal(nodes.Select(n => n.Name).Order(StringComparer.Ordinal), written);

        await using var again = Open(sample);
        Assert.Equal(nodes.Select(n => n.Id), again.Compile().Value!.Dag.Nodes.Select(n => n.Id));
    }

    [Fact]
    public async Task Messages_come_in_production_order_and_OnMessage_fires_in_lockstep()
    {
        var dir = Project(Raw,
            ("p.sql", "select id from {{ source('raw', 'a') }}\n"),
            ("q.sql", "select * from {{ source('raw', 'b') }}\n"),
            ("configs/p.yml", "pipeline: p\ncolumns:\n  - name: emial\n    redact: true\n"));
        var live = new List<HostMessage>();
        await using var session = Open(dir, new OpenOptions(OnMessage: live.Add));

        var result = await session.ValidateAsync(new ValidateOptions(Connect: false), CancellationToken.None);

        Assert.True(result.Ok, string.Join("; ", result.Errors));
        Assert.Equal(result.Messages, live);
        var warningAt = result.Messages.ToList().FindIndex(m => m.Warning?.Code == "PZ0403");
        Assert.True(warningAt >= 0);
        Assert.All(result.Messages.Take(warningAt + 1).Where(m => m.Warning is not null), m => Assert.Equal(HostMessageKind.Warning, m.Kind));
        var last = result.Messages[^1];
        Assert.Equal(HostMessageKind.Notice, last.Kind);
        Assert.Equal("dataset 'raw.b' has no columns: contract — 1 pipeline(s) not dry-compiled", last.Text);
        Assert.Equal(["raw.b"], result.Value!.UndeclaredDatasets);
        Assert.Equal(last.Text, Assert.Single(result.Notices));
        Assert.Contains(result.Warnings, w => w.Code == "PZ0403");
    }

    [Fact]
    public async Task Validate_and_plan_refuse_with_the_same_errors_and_report_every_one()
    {
        var dir = Project(
            Raw + "lake:\n  connector: localfiles\n  root: out\n",
            ("p.sql", "INSERT INTO {{ sink('lake', 'o', format: 'parquet', delimiter: ';') }}\nselect * from {{ source('raw', 'a') }}\n"),
            ("r.sql", "INSERT INTO {{ sink('lake', 'o2', format: 'parquet', delimiter: ',') }}\nselect * from {{ source('raw', 'c') }}\n"));
        await using var session = Open(dir);

        var validated = await session.ValidateAsync(new ValidateOptions(Connect: false), CancellationToken.None);
        var planned = await session.PlanAsync(new PlanOptions(), CancellationToken.None);

        Assert.False(validated.Ok, string.Join("; ", validated.Errors));
        Assert.False(planned.Ok);
        Assert.False(validated.IsFatal);
        Assert.Null(validated.Value);
        Assert.True(validated.Errors.Count(e => e.Message.Contains("'delimiter' is not an option of format 'parquet'")) == 2, string.Join(" | ", validated.Errors.Select(e => e.ToString())));
        Assert.Equal(
            validated.Errors.Select(e => e.Message).Order(StringComparer.Ordinal),
            planned.Errors.Select(e => e.Message).Order(StringComparer.Ordinal));
    }

    [Fact]
    public async Task PlanAsync_reports_the_selection_and_the_full_plan()
    {
        var dir = Project(Raw,
            ("p.sql", "select id from {{ source('raw', 'a') }}\n"),
            ("q.sql", "select * from {{ source('raw', 'b') }}\n"));
        await using var session = Open(dir);

        var all = await session.PlanAsync(new PlanOptions(), CancellationToken.None);
        var one = await session.PlanAsync(new PlanOptions(Names: ["p"]), CancellationToken.None);

        Assert.True(all.Ok && one.Ok);
        Assert.False(all.Value!.FilteredBySelection);
        Assert.Equal(all.Value.Plan.Nodes.Count, all.Value.Rows.Count);
        Assert.True(one.Value!.FilteredBySelection);
        Assert.True(one.Value.Rows.Count < one.Value.Plan.Nodes.Count);
        Assert.Equal(all.Value.Plan.Nodes.Count, one.Value.Plan.Nodes.Count);
    }

    [Fact]
    public async Task NoLockCheck_yields_an_advisory_through_the_sink_and_the_list()
    {
        var dir = Project(Raw, ("p.sql", "select id from {{ source('raw', 'a') }}\n"));
        File.WriteAllText(Path.Combine(dir, "project.yml"),
            "name: host_test\nversion: \"1.0\"\nconnectors:\n  - package: Acme.Connector\n    version: 1.0.0\n");
        LockFileWriter.Write(new LockFile(LockFileWriter.CurrentVersion, "linux-x64", []), Path.Combine(dir, "pz.lock.json"));
        var live = new List<HostMessage>();
        await using var session = Open(dir, new OpenOptions(OnMessage: live.Add));

        var result = await session.ValidateAsync(new ValidateOptions(Connect: false, NoLockCheck: true), CancellationToken.None);

        // The package ships nothing, so PZ0360 refuses it -- after the advisory was already emitted.
        Assert.False(result.Ok);
        Assert.Equal(PzErrorCode.ExternalConnectorNotOutOfProcess, Assert.Single(result.Errors).Code);
        var advisory = Assert.Single(result.Messages, m => m.Kind == HostMessageKind.Advisory);
        Assert.StartsWith("--no-lock-check set; skipping pz.lock.json drift verification", advisory.Text);
        Assert.Contains(advisory, live);
        Assert.Empty(result.Notices);
    }

    [Fact]
    public async Task Validate_and_plan_write_nothing_to_the_console()
    {
        var dir = Project(Raw,
            ("p.sql", "select id from {{ source('raw', 'a') }}\n"),
            ("q.sql", "select * from {{ source('raw', 'b') }}\n"),
            ("configs/p.yml", "pipeline: p\ncolumns:\n  - name: emial\n    redact: true\n"));
        var originalOut = Console.Out;
        var originalErr = Console.Error;
        Console.SetOut(new ThrowingWriter());
        Console.SetError(new ThrowingWriter());
        try
        {
            await using var session = Open(dir);
            Assert.True(session.Compile().Ok);
            Assert.True((await session.ValidateAsync(new ValidateOptions(Connect: false), CancellationToken.None)).Ok);
            var planned = await session.PlanAsync(new PlanOptions(), CancellationToken.None);
            Assert.True(planned.Ok);
            session.WritePlan(planned.Value!);
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }
    }

    [Fact]
    public void Open_reports_load_errors_rewritten_and_never_throws()
    {
        Directory.CreateDirectory(_work);
        var opened = new PzHost().Open(_work, new OpenOptions(RewriteLoadError: e => e with { Hint = "rewritten" }));

        Assert.False(opened.Ok);
        Assert.Null(opened.Value);
        Assert.All(opened.Errors, e => Assert.Equal("rewritten", e.Hint));
    }

    [Fact]
    public void Host_sources_never_use_the_console()
    {
        var offenders = Directory.EnumerateFiles(Path.Combine(RepoRoot(), "src", "Pz.Host"), "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}")
                && !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}"))
            .Where(f => File.ReadAllText(f).Contains("Console.", StringComparison.Ordinal))
            .ToList();
        Assert.Empty(offenders);
    }

    [Fact]
    public void Host_project_references_neither_the_cli_nor_the_mcp_server()
    {
        var references = File.ReadAllLines(Path.Combine(RepoRoot(), "src", "Pz.Host", "Pz.Host.csproj"))
            .Where(l => l.Contains("<ProjectReference", StringComparison.Ordinal)).ToList();
        Assert.NotEmpty(references);
        Assert.DoesNotContain(references, l => l.Contains("Pz.Cli", StringComparison.Ordinal));
        Assert.DoesNotContain(references, l => l.Contains("Pz.Mcp", StringComparison.Ordinal));
    }

    private static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
        {
            dir = dir.Parent;
        }

        return Assert.IsType<DirectoryInfo>(dir).FullName;
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target, overwrite: true);
        }
    }

    private sealed class ThrowingWriter : TextWriter
    {
        public override System.Text.Encoding Encoding => System.Text.Encoding.UTF8;

        public override void Write(char value) => throw new InvalidOperationException("Pz.Host wrote to the console");
    }
}
