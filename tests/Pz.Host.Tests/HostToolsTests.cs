using Pz.Engine.Dispatch;
using Pz.Core.Validation;
using Pz.Diagnostics.Rendering;

namespace Pz.Host.Tests;

// Console.Out/Error are process-global; the test that swaps them cannot overlap with anything else that writes.
[Collection("console-serialized")]
public sealed class HostToolsTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tools-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    /// <summary>A copy of the sample project with one finished run in it.</summary>
    private async Task<(string Dir, string RunId)> RanSample()
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), dir);
        var host = new PzHost();
        var opened = host.Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        var run = await session.RunAsync(
            new RunRequest { All = true }, new RunObserver(() => new JsonRenderer(TextWriter.Null)), CancellationToken.None);
        Assert.True(run.Ok, string.Join("; ", run.Errors));
        return (dir, run.Value!.RunId!);
    }

    private static string RunDir(string dir, string runId) => Path.Combine(dir, ".pz", "runs", runId);

    [Fact]
    public async Task Preview_reads_a_finished_run_and_computes_fresh()
    {
        var (dir, runId) = await RanSample();
        var host = new PzHost();

        var fromRun = await host.PreviewRunAsync(RunDir(dir, runId), runId, "stg_orders", 3, CancellationToken.None);
        Assert.True(fromRun.Ok, string.Join("; ", fromRun.Errors));
        Assert.Equal("run", fromRun.Value!.Mode);
        Assert.Equal(runId, fromRun.Value.RunId);
        Assert.InRange(fromRun.Value.Rows.Count, 1, 3);

        var notes = new List<string>();
        var fresh = await host.PreviewFreshAsync(
            new PreviewFreshRequest(dir, "stg_orders", 3, 20, OnNotice: notes.Add), CancellationToken.None);
        Assert.True(fresh.Ok, string.Join("; ", fresh.Errors));
        Assert.Equal("fresh", fresh.Value!.Mode);
        Assert.InRange(fresh.Value.Rows.Count, 1, 3);
        Assert.True(fresh.Value.Sliced);
    }

    [Theory]
    [InlineData("raw.customers", "raw.customers.email")]
    [InlineData("raw.customers", "customers.email")]
    [InlineData("raw.customers", "src_raw__customers.email")]
    [InlineData("src_raw__customers", "raw.customers.email")]
    [InlineData("src_raw__customers", "raw.cust*")]
    [InlineData("raw.customers", "*.email")]
    public async Task A_hidden_column_stays_hidden_in_run_and_fresh_previews_by_any_name(string asked, string rule)
    {
        var (dir, runId) = await RanSample();
        File.WriteAllText(Path.Combine(dir, "policy.yml"), $$"""
            version: 1
            environments:
              dev:
                human:
                  hide_columns: ["{{rule}}"]
            """);
        var host = new PzHost(new HostOptions { Environment = "dev" });
        var policy = host.ResolvePolicy(dir, "dev", null);
        Assert.True(policy.Ok, string.Join("; ", policy.Errors));

        var fresh = await host.PreviewFreshAsync(
            new PreviewFreshRequest(dir, asked, 3, 20) { Policy = policy.Value }, CancellationToken.None);
        Assert.True(fresh.Ok, string.Join("; ", fresh.Errors));
        Assert.True(fresh.Value!.Columns.Single(c => c.Name == "email").Redacted, $"fresh preview showed email to '{rule}'");

        var fromRun = await host.PreviewRunAsync(
            RunDir(dir, runId), runId, asked, 3, Pz.Engine.Preview.ActorKind.Human, CancellationToken.None, policy.Value);
        Assert.True(fromRun.Ok, string.Join("; ", fromRun.Errors));
        Assert.True(fromRun.Value!.Columns.Single(c => c.Name == "email").Redacted, $"run preview showed email to '{rule}'");
    }

    [Fact]
    public async Task Fresh_preview_of_an_unknown_node_is_an_error_not_a_node_failure()
    {
        var (dir, _) = await RanSample();

        var fresh = await new PzHost().PreviewFreshAsync(
            new PreviewFreshRequest(dir, "no_such_node", 3, 20), CancellationToken.None);

        Assert.False(fresh.Ok);
        Assert.Equal(PzErrorCode.SelectorNoMatch, Assert.Single(fresh.Errors).Code);
        Assert.False(fresh.NodeFailed);
        Assert.False(fresh.IsFatal);
    }

    [Fact]
    public async Task Fresh_preview_reports_a_bad_vars_object_as_PZ0102()
    {
        var (dir, _) = await RanSample();

        var fresh = await new PzHost().PreviewFreshAsync(
            new PreviewFreshRequest(dir, "stg_orders", 3, 20, VarsJson: "[1]"), CancellationToken.None);

        Assert.Equal(PzErrorCode.VarsInvalid, Assert.Single(fresh.Errors).Code);
    }

    [Fact]
    public async Task Staging_query_answers_over_the_run_and_the_redaction_refusal_is_the_callers_policy()
    {
        var (dir, runId) = await RanSample();
        var host = new PzHost();

        var answered = await host.QueryStagingAsync(
            RunDir(dir, runId), runId, "select count(*) as n from staging.stg_orders", 10,
            refuseRedactedRuns: false, CancellationToken.None);
        Assert.True(answered.Ok, string.Join("; ", answered.Errors));
        Assert.Single(answered.Value!.Rows);

        // Nothing in the sample is redacted, so a caller that refuses redacted runs still gets its answer: the
        // refusal is a parameter the MCP server sets, and the host applies nothing of its own.
        var strict = await host.QueryStagingAsync(
            RunDir(dir, runId), runId, "select count(*) as n from staging.stg_orders", 10,
            refuseRedactedRuns: true, CancellationToken.None);
        Assert.True(strict.Ok, string.Join("; ", strict.Errors));

        var missing = await host.QueryStagingAsync(
            Path.Combine(dir, ".pz", "runs", "nope"), "nope", "select 1", 10, false, CancellationToken.None);
        Assert.False(missing.Ok);
    }

    [Fact]
    public async Task State_and_runs_read_through_the_host()
    {
        var (dir, runId) = await RanSample();
        var host = new PzHost();
        var project = Assert.IsType<ProjectSession>(host.Open(dir).Value).Project;

        var stores = host.OpenReadyState(project, dir);
        var listed = host.ListRuns(stores.Readers.Artifacts, limit: 5);

        Assert.True(listed.Ok);
        var row = Assert.Single(listed.Value!);
        Assert.Equal(runId, row.RunId);
        Assert.Equal("run", row.Command);
        Assert.Empty(host.ListRuns(stores.Readers.Artifacts, limit: 0).Value!);
        Assert.NotNull(stores.Readers.Watermarks);
    }

    [Fact]
    public async Task Connectors_lists_the_builtins_with_their_tiers()
    {
        var (dir, _) = await RanSample();

        var listed = await new PzHost().ListConnectorsAsync(dir, null, null, CancellationToken.None);

        Assert.True(listed.Ok, string.Join("; ", listed.Errors));
        var local = Assert.Single(listed.Value!, c => c.Name == "localfiles");
        Assert.True(local.Builtin);
        Assert.Equal("pz (builtin)", local.Package);
        Assert.NotNull(local.SourceTier);
        Assert.NotNull(local.SinkTier);
        Assert.Equal(listed.Value!.Select(c => c.Name).Order(StringComparer.Ordinal), listed.Value!.Select(c => c.Name));
    }

    [Fact]
    public async Task Restore_of_a_project_with_only_builtin_connectors_is_a_no_op_that_writes_no_lock()
    {
        var (dir, _) = await RanSample();
        var seen = new List<HostMessage>();

        var restored = await new PzHost().RestoreAsync(dir, null, update: false, seen.Add, CancellationToken.None);

        Assert.True(restored.Ok);
        Assert.Equal(0, restored.Value!.Restored);
        Assert.Equal(
            ["note: Pz.Connector.LocalFiles is builtin in this pz version; declared version ignored",
                "nothing to restore (all declared connectors are builtin)"],
            restored.Messages.Select(m => m.Text));
        Assert.All(restored.Messages, m => Assert.Equal(HostMessageKind.Summary, m.Kind));
        Assert.Equal(restored.Messages, seen);
        Assert.False(File.Exists(Path.Combine(dir, "pz.lock.json")));
    }

    [Fact]
    public async Task Restore_of_a_directory_with_no_project_reports_the_load_errors()
    {
        Directory.CreateDirectory(_work);

        var restored = await new PzHost().RestoreAsync(_work, null, false, null, CancellationToken.None);

        Assert.False(restored.Ok);
        Assert.NotEmpty(restored.Errors);
    }

    [Fact]
    public void Scaffold_writes_the_template_names_it_and_refuses_a_second_time()
    {
        Directory.CreateDirectory(_work);
        var host = new PzHost();

        var made = host.Scaffold("My-Proj", _work, "minimal");

        Assert.True(made.Ok, string.Join("; ", made.Errors));
        Assert.Equal("my_proj", made.Value!.ProjectName);
        Assert.Equal(Path.Combine(_work, "My-Proj"), made.Value.TargetDir);
        Assert.Contains("name: my_proj", File.ReadAllText(Path.Combine(made.Value.TargetDir, "project.yml")));
        Assert.Equal(HostMessageKind.Advisory, made.Messages[0].Kind);
        Assert.StartsWith("'My-Proj' is not a valid pz project name", made.Messages[0].Text);
        Assert.Equal(
            [HostMessageKind.Summary, HostMessageKind.Summary], made.Messages.Skip(1).Select(m => m.Kind));
        Assert.StartsWith("scaffolded a new pz project 'my_proj' at ", made.Messages[1].Text);
        Assert.StartsWith("next steps:\n", made.Messages[2].Text);

        var again = host.Scaffold("My-Proj", _work, "minimal");
        Assert.Equal(PzErrorCode.InitTargetNotEmpty, Assert.Single(again.Errors).Code);

        var unknown = host.Scaffold("other", _work, "nope");
        Assert.Equal(PzErrorCode.InitTemplateUnknown, Assert.Single(unknown.Errors).Code);
        Assert.False(Directory.Exists(Path.Combine(_work, "other")));
    }

    [Fact]
    public void Explain_names_a_code_lists_all_and_refuses_an_unknown_one()
    {
        var one = PzHost.Explain(PzErrorCode.InitTargetNotEmpty, all: false);
        Assert.Equal(PzErrorCode.InitTargetNotEmpty, Assert.Single(one.Entries).Code);
        Assert.Null(one.Error);

        Assert.Equal(PzErrorCatalog.All.Count, PzHost.Explain(null, all: true).Entries.Count);

        var unknown = PzHost.Explain("PZ9999", all: false);
        Assert.Empty(unknown.Entries);
        Assert.Equal(PzErrorCode.ExplainCodeUnknown, unknown.Error!.Code);
    }

    [Fact]
    public async Task Every_tool_operation_writes_nothing_to_the_console()
    {
        var (dir, runId) = await RanSample();
        var host = new PzHost();
        var project = Assert.IsType<ProjectSession>(host.Open(dir).Value).Project;
        var originalOut = Console.Out;
        var originalErr = Console.Error;
        Console.SetOut(new ThrowingWriter());
        Console.SetError(new ThrowingWriter());
        try
        {
            Assert.True((await host.PreviewRunAsync(RunDir(dir, runId), runId, "stg_orders", 3, CancellationToken.None)).Ok);
            Assert.True((await host.PreviewFreshAsync(
                new PreviewFreshRequest(dir, "stg_orders", 3, 20), CancellationToken.None)).Ok);
            Assert.True((await host.QueryStagingAsync(
                RunDir(dir, runId), runId, "select 1 as one", 5, false, CancellationToken.None)).Ok);
            Assert.True(host.ListRuns(host.OpenReadyState(project, dir).Artifacts, null).Ok);
            Assert.True((await host.ListConnectorsAsync(dir, null, null, CancellationToken.None)).Ok);
            Assert.True((await host.RestoreAsync(dir, null, false, null, CancellationToken.None)).Ok);
            Assert.True(host.Scaffold("scaffolded", _work, "minimal").Ok);
            Assert.True(PzHost.Explain("PZ0130", all: false).Error is null);
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }
    }

    [Fact]
    public void Host_no_longer_exposes_its_internals_to_the_cli()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
        {
            dir = dir.Parent;
        }

        var csproj = File.ReadAllText(Path.Combine(Assert.IsType<DirectoryInfo>(dir).FullName, "src", "Pz.Host", "Pz.Host.csproj"));
        Assert.DoesNotContain("InternalsVisibleTo Include=\"Pz.Cli\"", csproj, StringComparison.Ordinal);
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
