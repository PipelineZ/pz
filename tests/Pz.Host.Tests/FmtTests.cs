using System.Text;
using Pz.Contracts;
using Pz.Core.Validation;
using Pz.TestSupport;

namespace Pz.Host.Tests;

public sealed class FmtTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-fmt-tests", Guid.NewGuid().ToString("N"));

    public FmtTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch (IOException) { /* best-effort cleanup */ }
    }

    private const string Connections =
        "raw:\n  connector: localfiles\n  root: data\nlake:\n  connector: localfiles\n  root: out\n";

    private string Project(string connections, params (string Name, string Sql)[] pipelines)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), "name: fmt-test\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        foreach (var (name, sql) in pipelines)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", name), sql);
        }

        return dir;
    }

    private static string Text(string dir, string file) => File.ReadAllText(Path.Combine(dir, file));

    private static string ManifestOf(string dir)
    {
        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));
        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        return Encoding.UTF8.GetString(ManifestJson.Write(result.Value! with { Project = "" }));
    }

    private static void ApplyAndCheck(string dir, FmtReport report)
    {
        var before = ManifestOf(dir);
        var applied = new PzHost().ApplyFmt(dir, report);
        Assert.True(applied.Applied, applied.Error?.Message);
        Assert.Equal(before, ManifestOf(dir));
        var again = new PzHost().Fmt(dir);
        Assert.True(again.Ok);
        Assert.True(again.Value!.Clean, "a second format still changed: " + string.Join(", ", again.Value.Changes.Select(c => c.File)));
    }

    [Fact]
    public void A_constant_sink_option_moves_into_a_new_entities_block_and_the_manifest_is_unchanged()
    {
        var dir = Project(Connections,
            ("a.sql", "INSERT INTO {{ sink('lake', 'out_a', strategy: 'replace', format: 'csv') }}\nselect 1 as id\n"));

        var result = new PzHost().Fmt(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var report = result.Value!;
        Assert.Equal(["connections.yml", "pipelines/a.sql"], report.Changes.Select(c => c.File));
        Assert.Single(report.Moved);
        ApplyAndCheck(dir, report);
        Assert.Equal(
            "raw:\n  connector: localfiles\n  root: data\nlake:\n  connector: localfiles\n  root: out\n  entities:\n" +
            "    out_a:\n      write:\n        strategy: replace\n        format: csv\n",
            Text(dir, "connections.yml"));
        Assert.Equal("INSERT INTO {{ sink('lake', 'out_a') }}\nselect 1 as id\n", Text(dir, "pipelines/a.sql"));
    }

    [Fact]
    public void A_source_read_moves_into_an_existing_entities_block_next_to_the_other_entities()
    {
        var connections = "raw:\n  connector: localfiles\n  root: data\n  entities:\n    other:\n      read:\n        format: csv\n";
        var dir = Project(connections,
            ("a.sql", "select * from {{ source('raw', 'items', format: 'csv', columns: { id: 'bigint', n: 'varchar' }, skip_rows: 1) }}\n"));

        var result = new PzHost().Fmt(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        ApplyAndCheck(dir, result.Value!);
        Assert.Equal(
            connections + "    items:\n      read:\n        format: csv\n        columns:\n          id: bigint\n          n: varchar\n        skip_rows: 1\n",
            Text(dir, "connections.yml"));
    }

    [Fact]
    public void Options_move_into_an_entity_that_has_the_other_direction_only()
    {
        var connections = "lake:\n  connector: localfiles\n  root: out\n  entities:\n    x:\n      read:\n        format: csv\n";
        var dir = Project(connections,
            ("a.sql", "INSERT INTO {{ sink('lake', 'x', strategy: 'replace') }}\nselect 1 as id\n"));

        var result = new PzHost().Fmt(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        ApplyAndCheck(dir, result.Value!);
        Assert.Equal(connections + "      write:\n        strategy: replace\n", Text(dir, "connections.yml"));
    }

    [Fact]
    public void Calls_whose_options_are_not_constant_or_look_like_credentials_stay_and_say_why()
    {
        var dir = Project(Connections,
            ("a.sql", "INSERT INTO {{ sink('lake', 'out_a', path: env('FMT_PATH')) }}\nselect 1 as id\n"),
            ("d.sql", "select * from {{ source('raw', 'd', format: 'csv', password: 'x') }}\n"));

        var result = new PzHost().Fmt(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        Assert.True(result.Value!.Clean);
        Assert.Empty(result.Value.Moved);
        Assert.Contains(result.Value.Kept, k => k.Contains("`path` is not a constant", StringComparison.Ordinal));
        Assert.Contains(result.Value.Kept, k => k.Contains("`password` looks like a credential", StringComparison.Ordinal));
    }

    [Fact]
    public void Paths_limit_what_is_formatted_and_a_move_needs_both_files()
    {
        var connections = "raw:\n  root: data\n  connector: localfiles\n";
        var dir = Project(connections,
            ("a.sql", "select * from {{ source('raw', 'a', format: 'csv') }}\n"));

        var onlyYaml = new PzHost().Fmt(dir, new FmtOptions([Path.Combine(dir, "connections.yml")]));
        Assert.True(onlyYaml.Ok);
        Assert.Equal(["connections.yml"], onlyYaml.Value!.Changes.Select(c => c.File));
        Assert.Contains(onlyYaml.Value.Kept, k => k.Contains("outside the paths", StringComparison.Ordinal));

        var outside = new PzHost().Fmt(dir, new FmtOptions([Path.Combine(_work, "elsewhere")]));
        Assert.Equal(PzErrorCode.FmtUnsafe, Assert.Single(outside.Errors).Code);
    }

    [Fact]
    public void The_fix_applies_to_crlf_files_with_a_byte_order_mark_and_keeps_both()
    {
        var dir = Project("");
        var yml = Path.Combine(dir, "connections.yml");
        File.WriteAllText(yml, "raw:\r\n  root: data\r\n  # where\r\n  connector: localfiles\r\n", new UTF8Encoding(true));

        var result = new PzHost().Fmt(dir);
        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var applied = new PzHost().ApplyFmt(dir, result.Value!);
        Assert.True(applied.Applied, applied.Error?.Message);

        var bytes = File.ReadAllBytes(yml);
        Assert.Equal([0xEF, 0xBB, 0xBF], bytes[..3]);
        Assert.Equal("raw:\r\n  # where\r\n  connector: localfiles\r\n  root: data\r\n", File.ReadAllText(yml));
    }

    [Fact]
    public void A_project_that_does_not_compile_is_refused_unless_forced_and_then_only_keys_are_ordered()
    {
        var dir = Project("raw:\n  root: data\n  connector: localfiles\n",
            ("a.sql", "select * from {{ source('nowhere', 'a') }}\n"));

        var refused = new PzHost().Fmt(dir);
        Assert.False(refused.Ok);
        Assert.NotEqual(PzErrorCode.FmtUnsafe, refused.Errors[0].Code);

        var forced = new PzHost().Fmt(dir, new FmtOptions(Force: true));
        Assert.True(forced.Ok);
        Assert.Equal(["connections.yml"], forced.Value!.Changes.Select(c => c.File));
    }

    [Fact]
    public void Every_template_sample_and_fixture_project_is_idempotent_and_keeps_its_manifest()
    {
        var root = LocalFeed.FindRepoRoot();
        var projects = new List<string>();
        foreach (var top in new[] { "templates", "samples", Path.Combine("tests", "fixtures")})
        {
            var path = Path.Combine(root, top);
            if (Directory.Exists(path))
            {
                projects.AddRange(Directory.EnumerateFiles(path, "project.yml", SearchOption.AllDirectories)
                    .Select(Path.GetDirectoryName)
                    .Where(d => d is not null && File.Exists(Path.Combine(d, "connections.yml")))!);
            }
        }

        var formatted = 0;
        var copies = 0;
        foreach (var source in projects.Order(StringComparer.Ordinal))
        {
            var copy = Path.Combine(_work, "copy" + copies++);
            CopyTree(source, copy);
            var result = new PzHost().Fmt(copy);
            if (!result.Ok)
            {
                // A fixture that is meant not to compile is refused for that, never for a guard failure.
                Assert.DoesNotContain(result.Errors, e => e.Code == PzErrorCode.FmtUnsafe);
                continue;
            }

            formatted++;
            var before = ManifestOf(copy);
            Assert.True(new PzHost().ApplyFmt(copy, result.Value!).Applied, source);
            Assert.True(before == ManifestOf(copy), "the manifest changed: " + source);
            var again = new PzHost().Fmt(copy);
            Assert.True(again.Ok && again.Value!.Clean, "not idempotent: " + source);
        }

        Assert.True(formatted >= 5, $"only {formatted} projects were formatted");
    }

    [Fact]
    public void The_templates_are_already_in_house_key_order()
    {
        // Their kwarg-versus-YAML spellings stay as written (they demonstrate both), so only key order is asked for.
        var root = LocalFeed.FindRepoRoot();
        foreach (var template in Directory.EnumerateDirectories(Path.Combine(root, "templates")))
        {
            var copy = Path.Combine(_work, "t-" + Path.GetFileName(template));
            CopyTree(template, copy);
            var result = new PzHost().Fmt(copy, new FmtOptions([Path.Combine(copy, "connections.yml")]));
            Assert.True(result.Ok, template);
            Assert.True(result.Value!.Clean, $"{Path.GetFileName(template)}: {string.Join(", ", result.Value.Changes.Select(c => c.Diff))}");
        }
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from))
        {
            File.Copy(file, Path.Combine(to, Path.GetFileName(file)));
        }

        foreach (var dir in Directory.EnumerateDirectories(from).Where(d => Path.GetFileName(d) is not (".pz" or "bin" or "obj" or "out")))
        {
            CopyTree(dir, Path.Combine(to, Path.GetFileName(dir)));
        }
    }
}
