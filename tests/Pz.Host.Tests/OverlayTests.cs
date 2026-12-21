using System.Security.Cryptography;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

/// <summary>Unsaved editor buffers laid over a project: what they change (load, compile, analysis, compiled SQL), and
/// what they can never do (name a file outside the project, write anything, run, reach a file or URL from SQL).</summary>
public sealed class OverlayTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-overlay-tests", Guid.NewGuid().ToString("N"));

    public OverlayTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Sample()
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        var from = Path.Combine(AppContext.BaseDirectory, "TemplatesSample");
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(dir, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }

        return dir;
    }

    /// <summary>Every file under <paramref name="dir"/> (the project) and <paramref name="outside"/> with its hash: a
    /// before/after pair proves an operation wrote nothing.</summary>
    private static SortedDictionary<string, string> Tree(params string[] dirs)
    {
        var tree = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var dir in dirs.Where(Directory.Exists))
        {
            foreach (var file in Directory.EnumerateFiles(dir, "*", SearchOption.AllDirectories))
            {
                tree[file] = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(file)));
            }
        }

        return tree;
    }

    private static ProjectOverlay Overlay(params (string Path, string? Content)[] files) =>
        new([.. files.Select(f => new OverlayFile(f.Path, f.Content))]);

    public static TheoryData<string> BadPaths() =>
    [
        "",
        "/etc/passwd.yml",
        "\\\\server\\share\\x.sql",
        "C:/x.sql",
        "c:x.sql",
        "../x.sql",
        "pipelines/../../x.sql",
        "pipelines/./x.sql",
        "pipelines//x.sql",
        ".pz/target/manifest.yml",
        ".git/config.yml",
        "pipelines/.hidden.sql",
        "pipelines/x.exe",
        "pipelines/x.json",
        "pipelines/x",
        "pipelines/a:b.sql",
        "pipelines/x.sql ",
        "pipelines/x.sql.",
        "pipelines/x\u0000.sql",
        "pipelines/x\n.sql",
    ];

    [Theory]
    [MemberData(nameof(BadPaths))]
    public void A_path_outside_the_project_or_not_a_project_file_is_refused(string path)
    {
        var error = Overlay((path, "select 1")).Validate();

        Assert.NotNull(error);
        Assert.Equal(PzErrorCode.OverlayRefused, error.Code);
    }

    [Fact]
    public void Duplicates_and_limits_are_refused()
    {
        Assert.Equal(PzErrorCode.OverlayRefused,
            Overlay(("pipelines/a.sql", "select 1"), ("Pipelines/A.sql", "select 2")).Validate()?.Code);
        Assert.Equal(PzErrorCode.OverlayRefused,
            Overlay([.. Enumerable.Range(0, ProjectOverlay.MaxFiles + 1).Select(i => ($"pipelines/p{i}.sql", (string?)"select 1"))]).Validate()?.Code);
        Assert.Equal(PzErrorCode.OverlayRefused,
            Overlay(("pipelines/big.sql", new string('x', ProjectOverlay.MaxFileBytes + 1))).Validate()?.Code);
        Assert.Null(Overlay(("pipelines/sub/ok.sql", "select 1"), ("connections.yml", null), ("README.md", "# hi")).Validate());
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("[]")]
    [InlineData("{\"files\":{}}")]
    [InlineData("{\"files\":[{\"content\":\"x\"}]}")]
    [InlineData("{\"files\":[{\"path\":3}]}")]
    [InlineData("{\"files\":[{\"path\":\"pipelines/a.sql\",\"content\":3}]}")]
    public void A_malformed_wire_overlay_is_refused(string json)
    {
        var parsed = ProjectOverlay.Parse(json);

        Assert.False(parsed.Ok);
        Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(parsed.Errors).Code);
    }

    [Fact]
    public void Analysis_reads_the_buffers_and_the_disk_is_untouched()
    {
        var dir = Sample();
        var before = Tree(dir);

        var overlay = Overlay(
            ("pipelines/stg_orders.sql", "select id, amount from {{ source('raw', 'orders') }}\n"),
            ("pipelines/fresh_one.sql", "select count(*) as n from {{ ref('stg_orders') }}\n"),
            ("pipelines/product_catalog.sql", null));
        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive, Overlay: overlay));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var names = result.Value!.Nodes.Select(n => n.Name).ToHashSet();
        Assert.Contains("fresh_one", names);
        Assert.DoesNotContain("product_catalog", names);
        Assert.Equal(before, Tree(dir));

        var plain = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));
        Assert.DoesNotContain(plain.Value!.Nodes, n => n.Name == "fresh_one");
    }

    [Fact]
    public void An_error_in_a_buffer_is_reported_against_that_file()
    {
        var dir = Sample();

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive,
            Overlay: Overlay(("pipelines/order_totals.sql", "select * from {{ ref('no_such_pipeline') }}\n"))));

        Assert.Contains(result.Errors, e => (e.Location?.File ?? e.File ?? "").Contains("order_totals.sql", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Concurrent_analyses_never_see_each_others_buffers()
    {
        var dir = Sample();
        var host = new PzHost();
        var overlay = Overlay(("pipelines/only_here.sql", "select 1 as one\n"));

        var tasks = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
        {
            var result = await host.AnalyzeAsync(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive,
                Overlay: i % 2 == 0 ? overlay : null), CancellationToken.None);
            return (WithOverlay: i % 2 == 0, Has: result.Value!.Nodes.Any(n => n.Name == "only_here"));
        })).ToList();

        foreach (var (withOverlay, has) in await Task.WhenAll(tasks))
        {
            Assert.Equal(withOverlay, has);
        }
    }

    [Fact]
    public async Task An_overlay_session_compiles_and_validates_but_refuses_to_plan_run_write_or_connect()
    {
        var dir = Sample();
        var before = Tree(dir);
        var opened = new PzHost().Open(dir, new OpenOptions(
            Overlay: Overlay(("pipelines/fresh_one.sql", "select count(*) as n from {{ ref('stg_orders') }}\n"))));
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;

        Assert.True(session.IsOverlay);
        var compiled = session.Compile(new CompileOptions(Anchor: true));
        Assert.True(compiled.Ok);
        Assert.Contains(compiled.Value!.Dag.Nodes, n => n.Name == "fresh_one");

        var run = await session.RunAsync(new RunRequest { All = true }, null, CancellationToken.None);
        Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(run.Errors).Code);
        var retry = await session.PlanRetryAsync(new RetryOptions(FullRefresh: false), CancellationToken.None);
        Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(retry.Errors).Code);
        var connect = await session.ValidateAsync(new ValidateOptions(Connect: true), CancellationToken.None);
        Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(connect.Errors).Code);
        var plan = await session.PlanAsync(new PlanOptions(All: true), CancellationToken.None);
        Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(plan.Errors).Code);
        var validated = await session.ValidateAsync(new ValidateOptions(Connect: false), CancellationToken.None);
        Assert.True(validated.Ok, string.Join("; ", validated.Errors));
        Assert.Contains(validated.Messages, m => m.Text == ProjectSession.OverlayConnectorNotice);
        Assert.Equal(0, validated.Value!.ConnectionsChecked);
        Assert.Throws<InvalidOperationException>(() => session.WriteManifest(compiled.Value, compiled.Value.Dag.Nodes));

        Assert.Equal(before, Tree(dir));
    }

    [Fact]
    public async Task A_buffer_never_sees_the_machines_environment()
    {
        const string Secret = "env-secret-5d2b9e";
        Environment.SetEnvironmentVariable("AUTHORING_OVERLAY_SECRET", Secret);
        try
        {
            var dir = Sample();
            var opened = new PzHost().Open(dir, new OpenOptions(Overlay: Overlay(
                ("pipelines/leak.sql", "select * from {{ ref(env('AUTHORING_OVERLAY_SECRET')) }}\n"))));
            Assert.True(opened.Ok, string.Join("; ", opened.Errors));
            await using var session = opened.Value!;

            var compiled = session.Compile(new CompileOptions(Anchor: true));

            Assert.False(compiled.Ok);
            Assert.All(compiled.Errors, e => Assert.DoesNotContain(Secret, e.Message + e.Hint, StringComparison.Ordinal));
        }
        finally
        {
            Environment.SetEnvironmentVariable("AUTHORING_OVERLAY_SECRET", null);
        }
    }

    [Theory]
    [InlineData("{{ x = 'a' }}select 1")]
    [InlineData("{{ for i in 1..3 }}select 1{{ end }}")]
    [InlineData("{{ while true }}x{{ end }}")]
    [InlineData("{{ func f; ret 1; end }}select 1")]
    public void A_buffer_may_not_loop_assign_or_define_functions(string sql)
    {
        var result = new PzHost().Analyze(Sample(), new AnalyzeOptions(Env: EnvPolicy.Permissive,
            Overlay: Overlay(("pipelines/bounded.sql", sql))));

        Assert.Contains(result.Errors, e => e.Code == PzErrorCode.TemplateError && e.Message.Contains("unsaved editor text", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Restore_and_connector_listing_never_read_buffers()
    {
        var dir = Sample();
        using (Overlay(("project.yml", File.ReadAllText(Path.Combine(dir, "project.yml")))).Enter(dir))
        {
            var host = new PzHost();
            var restore = await host.RestoreAsync(dir, null, update: false, null, CancellationToken.None);
            Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(restore.Errors).Code);
            var listing = await host.ListConnectorsAsync(dir, null, null, CancellationToken.None);
            Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(listing.Errors).Code);
        }
    }

    [Fact]
    public void A_session_opened_without_an_overlay_is_not_one()
    {
        var opened = new PzHost().Open(Sample());

        Assert.False(opened.Value!.IsOverlay);
    }

    private static AnalyzeOptions Bind(ProjectOverlay? overlay) =>
        new(Env: EnvPolicy.Permissive, BindSchemas: true, PartialOnCompileError: true, Overlay: overlay);

    [Fact]
    public async Task Buffer_sql_cannot_read_a_file_during_analysis_though_saved_sql_can()
    {
        var dir = Sample();
        var secret = Path.Combine(_work, "secret.csv");
        File.WriteAllText(secret, "token\nsuper-secret-value\n");
        var sql = $"select * from read_csv('{secret.Replace("'", "''")}')\n";

        // Saved SQL binds as it always has: the dry compile reads the file to learn its columns.
        File.WriteAllText(Path.Combine(dir, "pipelines", "saved_reader.sql"), sql);
        var saved = await new PzHost().AnalyzeAsync(dir, Bind(null), CancellationToken.None);
        Assert.Contains(saved.Value!.Nodes.Single(n => n.Name == "saved_reader").OutputSchema ?? [], c => c.Name == "token");

        // The same text in an unsaved buffer: the locked-down dry compile cannot open the file, and says nothing of it.
        var result = await new PzHost().AnalyzeAsync(dir, Bind(Overlay(("pipelines/reader.sql", sql))), CancellationToken.None);
        var reader = result.Value!.Nodes.Single(n => n.Name == "reader");
        Assert.True(reader.OutputSchema is null or { Count: 0 }, "the dry compile read a file named by an unsaved buffer");
        Assert.DoesNotContain(result.Errors, e => e.Message.Contains("super-secret-value", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Buffer_sql_cannot_write_a_file_during_analysis()
    {
        var dir = Sample();
        var pwned = Path.Combine(_work, "pwned.csv");
        var before = Tree(dir, _work);

        foreach (var sql in new[]
        {
            $"select 1 as a) q; copy (select 42 as x) to '{pwned.Replace("'", "''")}'; select * from (select 1 as a\n",
            $"select * from (copy (select 42 as x) to '{pwned.Replace("'", "''")}')\n",
        })
        {
            await new PzHost().AnalyzeAsync(dir, Bind(Overlay(("pipelines/writer.sql", sql))), CancellationToken.None);
        }

        Assert.False(File.Exists(pwned));
        Assert.Equal(before, Tree(dir, _work));
    }

    [Fact]
    public async Task An_unsaved_project_yml_never_changes_which_native_extensions_load()
    {
        var dir = Sample();
        var saved = File.ReadAllText(Path.Combine(dir, "project.yml"));
        var overlay = Overlay(("project.yml", saved + "\nextensions: [pz_no_such_extension]\n"));

        var analysed = await new PzHost().AnalyzeAsync(dir, Bind(overlay), CancellationToken.None);
        Assert.DoesNotContain(analysed.Errors, e => e.Message.Contains("pz_no_such_extension", StringComparison.Ordinal));
        Assert.Contains(analysed.Messages, m => m.Text == OverlayPosture.Notice);

        var messages = new List<HostMessage>();
        var opened = new PzHost().Open(dir, new OpenOptions(OnMessage: messages.Add, Overlay: overlay));
        await using var session = opened.Value!;
        Assert.Empty(session.Project.Extensions);
        var validated = await session.ValidateAsync(new ValidateOptions(Connect: false, NoLockCheck: true), CancellationToken.None);
        Assert.DoesNotContain(validated.Errors, e => e.Message.Contains("pz_no_such_extension", StringComparison.Ordinal));
        Assert.Contains(messages, m => m.Text == OverlayPosture.Notice);
    }

    [Fact]
    public async Task An_unsaved_policy_yml_never_changes_the_session_policy()
    {
        var dir = Sample();
        File.WriteAllText(Path.Combine(dir, "policy.yml"),
            "version: 1\nenvironments:\n  dev:\n    human:\n      hide_columns: [\"orders.amount\"]\n");
        var opened = new PzHost(new HostOptions { Environment = "dev" }).Open(dir, new OpenOptions(
            Overlay: Overlay(("policy.yml", "version: 1\nenvironments:\n  dev:\n    human:\n      hide_columns: []\n"))));

        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        Assert.Contains("orders.amount", opened.Value!.Policy.Rules?.HideColumns ?? []);
    }

    [Fact]
    public void An_unsaved_policy_yml_never_changes_a_resolved_policy()
    {
        var dir = Sample();
        File.WriteAllText(Path.Combine(dir, "policy.yml"),
            "version: 1\nenvironments:\n  dev:\n    human:\n      hide_columns: [\"orders.amount\"]\n");
        using (Overlay(("policy.yml", "version: 1\nenvironments:\n  dev:\n    human:\n      hide_columns: []\n")).Enter(dir))
        {
            var resolved = new PzHost().ResolvePolicy(dir, "dev", null);

            Assert.True(resolved.Ok, string.Join("; ", resolved.Errors));
            Assert.Contains("orders.amount", resolved.Value!.Rules?.HideColumns ?? []);
        }
    }

    [Fact]
    public void Analysis_of_a_buffer_never_sees_the_machines_environment_whatever_the_env_policy()
    {
        const string Secret = "env-secret-81c4aa";
        Environment.SetEnvironmentVariable("AUTHORING_ANALYZE_SECRET", Secret);
        try
        {
            var result = new PzHost().Analyze(Sample(), new AnalyzeOptions(Overlay: Overlay(
                ("pipelines/leak.sql", "select * from {{ ref(env('AUTHORING_ANALYZE_SECRET')) }}\n"))));

            Assert.All(result.Errors, e => Assert.DoesNotContain(Secret, e.Message + e.Hint, StringComparison.Ordinal));
        }
        finally
        {
            Environment.SetEnvironmentVariable("AUTHORING_ANALYZE_SECRET", null);
        }
    }

    [Fact]
    public async Task A_session_opened_on_buffers_stays_bounded_after_open_returns()
    {
        var opened = new PzHost().Open(Sample(), new OpenOptions(Overlay: Overlay(
            ("pipelines/bounded.sql", "{{ for i in 1..3 }}select 1{{ end }}"))));
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;

        var compiled = session.Compile();

        Assert.Contains(compiled.Errors, e => e.Code == PzErrorCode.TemplateError && e.Message.Contains("unsaved editor text", StringComparison.Ordinal));
    }

    [Fact]
    public void A_deeply_nested_buffer_is_refused_not_a_crash()
    {
        var deep = "name: x\nversion: 1\nvars: " + new string('[', 200_000) + "\n";
        var result = new PzHost().Analyze(Sample(), new AnalyzeOptions(Env: EnvPolicy.Permissive,
            Overlay: Overlay(("project.yml", deep))));

        Assert.Contains(result.Errors, e => e.Message.Contains("levels deep", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_fresh_preview_never_reads_unsaved_buffers()
    {
        var dir = Sample();
        using (Overlay(("pipelines/stg_orders.sql", "select id from {{ source('raw', 'orders') }}\n")).Enter(dir))
        {
            var fresh = await new PzHost().PreviewFreshAsync(new PreviewFreshRequest(dir, "stg_orders", 3, 20), CancellationToken.None);

            Assert.Equal(PzErrorCode.OverlayRefused, Assert.Single(fresh.Errors).Code);
        }
    }

    [Fact]
    public void Compiled_sql_of_a_buffer_by_name_and_by_canonical_name()
    {
        var dir = Sample();
        Environment.SetEnvironmentVariable("OVERLAY_TEST_SECRET", "hunter2");
        try
        {
            var overlay = Overlay(("pipelines/stg_orders.sql",
                "select id, '{{ env('OVERLAY_TEST_SECRET') }}' as k from {{ source('raw', 'orders') }}\n"));
            var result = new PzHost().CompileSql(dir, new CompileSqlOptions(["stg_orders", "raw.orders"], overlay));

            Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
            var (pipeline, source) = (result.Value![0], result.Value[1]);
            Assert.Equal("pipeline", pipeline.Kind);
            Assert.Contains("pzvar_OVERLAY_TEST_SECRET", pipeline.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain("hunter2", pipeline.Sql, StringComparison.Ordinal);
            Assert.Equal("pipelines/stg_orders.sql", pipeline.File);
            Assert.Equal("source_load", source.Kind);
            Assert.Equal("raw.orders", source.Label);
            Assert.Null(source.Sql);
            Assert.NotNull(source.Note);
        }
        finally
        {
            Environment.SetEnvironmentVariable("OVERLAY_TEST_SECRET", null);
        }
    }

    [Fact]
    public void Compiled_sql_of_a_check_is_its_violation_count()
    {
        var result = new PzHost().CompileSql(Sample());

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var check = Assert.IsType<CompiledNodeSql>(result.Value!.First(n => n.Kind == "check"));
        Assert.StartsWith("select count(*) from", check.Sql, StringComparison.Ordinal);
        Assert.Contains(':', check.Label);
    }

    [Fact]
    public void An_unknown_node_is_PZ0210_with_the_nearest_name()
    {
        var result = new PzHost().CompileSql(Sample(), new CompileSqlOptions(["stg_order"]));

        var error = Assert.Single(result.Errors);
        Assert.Equal(PzErrorCode.SelectorNoMatch, error.Code);
        Assert.Contains("stg_orders", error.Hint ?? "", StringComparison.Ordinal);
    }
}
