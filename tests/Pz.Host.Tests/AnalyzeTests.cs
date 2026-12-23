using Pz.Contracts;

namespace Pz.Host.Tests;

public sealed class AnalyzeTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public AnalyzeTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Project(string connections, string package, params (string Name, string Sql)[] pipelines)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines"));
        File.WriteAllText(Path.Combine(dir, "project.yml"),
            $"name: analysed\nversion: 0.2.0\nconnectors:\n  - package: {package}\n    version: 0.1.0\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        foreach (var (name, sql) in pipelines)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", name), sql);
        }

        return dir;
    }

    private const string Pg =
        "pg:\n  connector: postgres\n  host: ${PG_HOST}\n  port: 5432\n  database: shop\n  user: app\n" +
        "  password: ${PG_PASSWORD}\n";

    private const string PgSql = "select * from {{ source('pg', 'public.orders') }}\n";

    [Fact]
    public void The_manifest_lists_vars_and_withholds_any_read_from_the_environment_or_named_like_a_credential()
    {
        var dir = Project("files:\n  connector: localfiles\n  path: data\n", "Pz.Connector.LocalFiles");
        File.AppendAllText(Path.Combine(dir, "project.yml"),
            "vars:\n  region:\n    type: string\n    default: eu\n    description: Sales region\n    options: [eu, us]\n" +
            "  batch:\n    type: integer\n    default: ${BATCH}\n  api_token: tok-literal-value\n  plain: 3\n");

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Environment: new Dictionary<string, string> { ["BATCH"] = "48213" }));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var vars = result.Value!.Vars!.ToDictionary(v => v.Name);
        Assert.Equal(("string", "eu", "Sales region", false), (vars["region"].Type, vars["region"].Default!.ToString(),
            vars["region"].Description, vars["region"].Withheld));
        Assert.Equal(["eu", "us"], vars["region"].Options!.Select(o => o!.ToString()));
        Assert.True(vars["batch"].Withheld);
        Assert.Null(vars["batch"].Default);
        Assert.True(vars["api_token"].Withheld);
        Assert.Null(vars["api_token"].Default);
        Assert.Equal("3", vars["plain"].Default!.ToJsonString());
        var json = System.Text.Json.JsonSerializer.Serialize(result.Value);
        Assert.DoesNotContain("48213", json, StringComparison.Ordinal);
        Assert.DoesNotContain("tok-literal-value", json, StringComparison.Ordinal);
    }

    [Fact]
    public void The_sample_analyses_to_the_manifest_the_compile_writes()
    {
        var sample = Path.Combine(_work, "sample");
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), sample);

        var result = new PzHost().Analyze(sample);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        Assert.Equal("pz_new_project", manifest.Project);
        Assert.Equal("0.1.0", manifest.Version);
        Assert.Contains(manifest.Nodes, n => n.Kind == "pipeline" && n.Name == "stg_orders");
        var read = manifest.Nodes.First(n => n.Kind == "source_load" && n.Entity == "orders");
        Assert.Equal(("raw", "localfiles", "read"), (read.Connection, read.Connector, read.Direction));
        var write = manifest.Nodes.First(n => n.Kind == "sink_write");
        Assert.Equal("write", write.Direction);
        Assert.All(manifest.Nodes, n => Assert.Equal(n.DependsOn.Order(StringComparer.Ordinal), n.DependsOn));

        var lake = Assert.Single(manifest.Connections!, c => c.Name == "lake");
        Assert.Equal("out", lake.Settings["root"]);
        Assert.False(Directory.Exists(Path.Combine(sample, ".pz")), "analysis must not write into the project");
        Assert.Equal(manifest.Nodes.Select(n => n.Id),
            new PzHost().Analyze(sample).Value!.Nodes.Select(n => n.Id));
    }

    [Fact]
    public void A_strict_analysis_reports_an_unset_variable_without_throwing()
    {
        var dir = Project(Pg, "Pz.Connector.Postgres", ("p.sql", PgSql));

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Environment: new Dictionary<string, string>()));

        Assert.False(result.Ok);
        Assert.Null(result.Value);
        Assert.Contains(result.Errors, e => e.Message.Contains("PG_HOST", StringComparison.Ordinal));
    }

    [Fact]
    public void A_permissive_analysis_names_the_variables_and_never_lists_a_write_only_option()
    {
        var dir = Project(Pg, "Pz.Connector.Postgres", ("p.sql", PgSql));

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        Assert.Equal(["PG_HOST", "PG_PASSWORD"], manifest.ReferencedVariables);
        var pg = Assert.Single(manifest.Connections!);
        Assert.Equal("pzvar_PG_HOST", pg.Settings["host"]);
        Assert.Equal("5432", pg.Settings["port"]);
        Assert.Equal("shop", pg.Settings["database"]);
        Assert.Equal("app", pg.Settings["user"]);
        Assert.DoesNotContain("password", pg.Settings.Keys);
        Assert.DoesNotContain(pg.Settings.Values, v => v.Contains("PG_PASSWORD", StringComparison.Ordinal));
    }

    [Fact]
    public void A_connector_with_no_schema_information_lists_only_location_keys_and_strips_credentials()
    {
        var dir = Project(
            "acme:\n  connector: acme\n  host: db.example.com\n  endpoint: https://u:p%40ss@h.example:9/p?sig=abc&x=1\n" +
            "  api_token: t0ps3cret\n  region: eu\n  max_rows: 5\n",
            "Acme.Connector",
            ("p.sql", "select * from {{ source('acme', 'things') }}\n"));

        var result = new PzHost().Analyze(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var acme = Assert.Single(result.Value!.Connections!);
        Assert.Equal(["endpoint", "host", "region"], acme.Settings.Keys.Order(StringComparer.Ordinal));
        Assert.Equal("https://h.example:9/p", acme.Settings["endpoint"]);
    }

    [Fact]
    public void A_project_that_does_not_compile_comes_back_as_errors()
    {
        var dir = Project(Pg, "Pz.Connector.Postgres", ("p.sql", "select * from {{ source('nope', 'x') }}\n"));

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));

        Assert.False(result.Ok);
        Assert.NotEmpty(result.Errors);
        Assert.Null(result.Value);
    }

    [Theory]
    [InlineData("https://u:p@host/db?token=abc&x=1", "https://host/db")]
    [InlineData("https://host/db?sig=1&sv=2", "https://host/db")]
    [InlineData("Server=h;Database=d;Password=hunter2;User Id=u", "Server=h;Database=d")]
    [InlineData("postgres://h;Database=dw;Password=x", "postgres://h;Database=dw")]
    [InlineData("./data/orders.csv", "./data/orders.csv")]
    public void StripCredentials_keeps_the_place_and_drops_what_opens_it(string input, string expected) =>
        Assert.Equal(expected, ManifestBuilder.StripCredentials(input));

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
}
