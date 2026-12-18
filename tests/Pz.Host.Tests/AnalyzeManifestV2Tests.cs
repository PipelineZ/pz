using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Pz.Contracts;

namespace Pz.Host.Tests;

public sealed class AnalyzeManifestV2Tests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public AnalyzeManifestV2Tests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Project(string connections, string[]? packages, params (string Name, string Sql)[] pipelines)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines"));
        var yml = "name: analysed\nversion: 0.2.0\n";
        if (packages is { Length: > 0 })
        {
            yml += "connectors:\n" + string.Concat(packages.Select(p => $"  - package: {p}\n    version: 0.1.0\n"));
        }

        File.WriteAllText(Path.Combine(dir, "project.yml"), yml);
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        foreach (var (name, sql) in pipelines)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", name), sql);
        }

        return dir;
    }

    private static string Json(Manifest manifest) => Encoding.UTF8.GetString(ManifestJson.Write(manifest));

    private static JsonElement Schema(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.Clone();
    }

    private const string AcmeSchema = """
        { "type": "object", "properties": {
            "path": { "type": "string" },
            "token": { "type": "string", "writeOnly": true },
            "retries": { "type": "integer" },
            "flag": { "type": "boolean" },
            "tags": { "type": "array", "items": { "type": "string" } },
            "filters": { "type": "array", "items": { "type": "object", "properties": {
                "column": { "type": "string" }, "secret": { "type": "string", "writeOnly": true } } } },
            "auth": { "type": "object", "properties": {
                "user": { "type": "string" }, "password": { "type": "string", "writeOnly": true },
                "inner": { "type": "object", "properties": { "url": { "type": "string" } } } } },
            "headers": { "type": "object", "additionalProperties": { "type": "string" } } } }
        """;

    [Fact]
    public void Options_keep_nested_maps_and_scalar_lists_the_schema_declares_and_sort_ordinally()
    {
        var options = new Dictionary<string, object?>
        {
            ["tags"] = new List<object?> { "a", "b" },
            ["retries"] = 3,
            ["flag"] = true,
            ["auth"] = new Dictionary<string, object?>
            {
                ["user"] = "app",
                ["inner"] = new Dictionary<string, object?> { ["url"] = "https://u:pw@h.example/x?sig=abc&k=1" },
            },
            ["filters"] = new List<object?>
            {
                new Dictionary<string, object?> { ["column"] = "id", ["secret"] = "S3CRET" },
            },
            ["path"] = "data/o.csv",
        };

        var result = ManifestBuilder.Options(options, Schema(AcmeSchema))!;

        Assert.Equal(["auth", "filters", "flag", "path", "retries", "tags"], result.Select(p => p.Key));
        Assert.Equal("a", result["tags"]![0]!.GetValue<string>());
        Assert.Equal(3, result["retries"]!.GetValue<long>());
        Assert.Equal("app", result["auth"]!["user"]!.GetValue<string>());
        Assert.Equal("https://h.example/x?k=1", result["auth"]!["inner"]!["url"]!.GetValue<string>());
        Assert.Equal("id", result["filters"]![0]!["column"]!.GetValue<string>());
        Assert.Null(result["filters"]![0]!["secret"]);
    }

    [Fact]
    public void Options_drop_write_only_undeclared_and_undescribed_nested_values()
    {
        var options = new Dictionary<string, object?>
        {
            ["token"] = "S3CRET",
            ["undeclared"] = "S3CRET",
            ["headers"] = new Dictionary<string, object?> { ["Authorization"] = "S3CRET" },
            ["auth"] = new Dictionary<string, object?> { ["password"] = "S3CRET", ["extra"] = "S3CRET" },
        };

        var result = ManifestBuilder.Options(options, Schema(AcmeSchema));

        Assert.Null(result);
    }

    [Fact]
    public void Without_a_schema_only_location_keys_survive_at_every_depth_and_credentials_are_stripped()
    {
        var options = new Dictionary<string, object?>
        {
            ["api_token"] = "S3CRET",
            ["host"] = "db.example.com",
            ["endpoint"] = "https://u:S3CRET@h.example:9/p?sig=S3CRET&x=1",
            ["nested"] = new Dictionary<string, object?> { ["region"] = "eu", ["password"] = "S3CRET" },
            ["root"] = new Dictionary<string, object?> { ["path"] = "a", ["token"] = "S3CRET" },
            ["port"] = new List<object?> { 1, 2 },
        };

        var result = ManifestBuilder.Options(options, null)!;

        Assert.Equal(["endpoint", "host", "port", "root"], result.Select(p => p.Key));
        Assert.Equal("https://h.example:9/p?x=1", result["endpoint"]!.GetValue<string>());
        Assert.Equal("a", result["root"]!["path"]!.GetValue<string>());
        Assert.Null(result["root"]!["token"]);
        Assert.DoesNotContain("S3CRET", result.ToJsonString(), StringComparison.Ordinal);
    }

    private const string Sample = """
        raw:
          connector: localfiles
          entities:
            orders:
              read:
                path: data/orders.csv
                format: csv
                columns:
                  id: bigint
                  amount: double
        lake:
          connector: localfiles
          root: out
        """;

    private const string SampleSql =
        "INSERT INTO {{ sink('lake', 'totals', strategy: 'replace', format: 'csv') }}\n" +
        "select id, amount from {{ source('raw', 'orders') }}\n";

    [Fact]
    public void Node_options_connection_file_entities_and_lock_file_are_listed()
    {
        var dir = Project(Sample, null, ("p.sql", SampleSql));

        var result = new PzHost().Analyze(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        var read = Assert.Single(manifest.Nodes, n => n.Direction == "read");
        Assert.Equal("data/orders.csv", read.Options!["path"]!.GetValue<string>());
        Assert.Equal("csv", read.Options["format"]!.GetValue<string>());
        Assert.Null(read.Options["columns"]);
        var write = Assert.Single(manifest.Nodes, n => n.Direction == "write");
        Assert.Equal("csv", write.Options!["format"]!.GetValue<string>());

        var raw = Assert.Single(manifest.Connections!, c => c.Name == "raw");
        Assert.Equal("connections.yml", raw.File);
        var orders = Assert.Single(raw.Entities!);
        Assert.Equal(("orders", 2), (orders.Name, orders.ColumnCount));
        Assert.Equal(["id:bigint", "amount:double"], orders.Columns!.Select(c => $"{c.Name}:{c.Type}"));
        Assert.Empty(manifest.Connectors!);
        Assert.Equal(new ManifestLockFile { Present = false, Path = "pz.lock.json" }, manifest.LockFile);
        Assert.Empty(manifest.CdcDatasets!);
        Assert.Null(manifest.Nodes.First(n => n.Kind == "pipeline").OutputSchema);

        File.WriteAllText(Path.Combine(dir, "pz.lock.json"), "{}");
        Assert.True(new PzHost().Analyze(dir).Value!.LockFile!.Present);
    }

    [Fact]
    public void Declared_connector_packages_exclude_builtins()
    {
        var dir = Project(
            "acme:\n  connector: acme\n  host: h\n", ["Pz.Connector.LocalFiles", "Acme.Connector"],
            ("p.sql", "select * from {{ source('acme', 'things') }}\n"));

        var manifest = new PzHost().Analyze(dir).Value!;

        var package = Assert.Single(manifest.Connectors!);
        Assert.Equal(("Acme.Connector", "0.1.0"), (package.Id, package.Version));
    }

    [Fact]
    public void Cdc_datasets_name_connection_entity_connector_slot_and_reading_node()
    {
        var dir = Project(
            "acme:\n  connector: acme\n  entities:\n    things:\n      read:\n        sync:\n          mode: cdc\n          slot: s1\n" +
            "    plain:\n      read:\n        path: p\n",
            ["Acme.Connector"],
            ("p.sql", "select * from {{ source('acme', 'things') }}\n"));

        var result = new PzHost().Analyze(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var cdc = Assert.Single(result.Value!.CdcDatasets!);
        Assert.Equal(("acme", "things", "acme", "s1"), (cdc.Connection, cdc.Entity, cdc.Connector, cdc.Slot));
        var reader = result.Value.Nodes.Single(n => n.Direction == "read" && n.Entity == "things");
        Assert.Equal(reader.Id, cdc.NodeId);
    }

    [Fact]
    public void A_compile_error_returns_a_partial_manifest_with_the_referenced_variables()
    {
        var dir = Project(
            "pg:\n  connector: postgres\n  host: ${PG_HOST}\n  password: ${PG_PASSWORD}\n" +
            "  entities:\n    orders:\n      read:\n        columns:\n          id: bigint\n",
            ["Pz.Connector.Postgres"],
            ("p.sql", "select * from {{ source('nope', 'x') }}\n"));

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive, PartialOnCompileError: true));

        Assert.False(result.Ok);
        Assert.NotEmpty(result.Errors);
        var partial = result.Value!;
        Assert.Empty(partial.Nodes);
        Assert.Equal(["PG_HOST", "PG_PASSWORD"], partial.ReferencedVariables);
        var pg = Assert.Single(partial.Connections!);
        Assert.Equal("pzvar_PG_HOST", pg.Settings["host"]);
        Assert.DoesNotContain("password", pg.Settings.Keys);
        Assert.Equal("orders", Assert.Single(pg.Entities!).Name);
        Assert.NotNull(partial.LockFile);
        Assert.DoesNotContain("pzvar_PG_PASSWORD", Json(partial), StringComparison.Ordinal);
    }

    [Fact]
    public void A_load_error_still_has_no_manifest()
    {
        var dir = Project("pg:\n  connector: postgres\n  host: ${PG_HOST}\n", null, ("p.sql", "select 1\n"));

        var result = new PzHost().Analyze(dir, new AnalyzeOptions(Environment: new Dictionary<string, string>()));

        Assert.False(result.Ok);
        Assert.Null(result.Value);
    }

    [Fact]
    public void A_secret_in_every_option_position_never_reaches_the_serialized_manifest()
    {
        const string canary = "CANARY9zq";
        var dir = Project(
            $"""
            acme:
              connector: acme
              host: db.example.com
              password: {canary}
              token: {canary}
              endpoint: "https://user:{canary}@h.example/p?sig={canary}&x=1"
              extra:
                key: {canary}
              entities:
                things:
                  read:
                    api_token: {canary}
                    path: "https://user:{canary}@files.example/a?sig={canary}&token={canary}"
                    region: eu
                    nested:
                      password: {canary}
                      secret_list: [{canary}, {canary}]
                      host: "https://u:{canary}@h2.example"
            pg:
              connector: postgres
              host: db.example.com
              user: app
              password: {canary}
              connection_string: "Server=h;Database=d;Password={canary}"
            lake:
              connector: localfiles
              root: "out"
              password: {canary}
            """,
            ["Acme.Connector", "Pz.Connector.Postgres"],
            ("p.sql",
                $"INSERT INTO {{{{ sink('lake', 'totals', strategy: 'replace', format: 'csv', path: 'https://u:{canary}@x.example/o?sig={canary}') }}}}\n" +
                "select * from {{ source('acme', 'things') }}\n"),
            ("q.sql", "select * from {{ source('pg', 'public.orders') }}\n"));

        var result = new PzHost().Analyze(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var json = Json(result.Value!);
        Assert.DoesNotContain(canary, json, StringComparison.Ordinal);
        Assert.DoesNotContain(canary, string.Join('\n', result.Messages.Select(m => m.Text)), StringComparison.Ordinal);
        Assert.Contains("db.example.com", json, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Schemas_bind_the_join_pipeline_and_skip_a_pipeline_over_an_undeclared_upstream()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  entities:\n" +
            "    orders:\n      read:\n        path: o.csv\n        format: csv\n        columns:\n          id: bigint\n          cust: varchar\n" +
            "    custs:\n      read:\n        path: c.csv\n        format: csv\n        columns:\n          cust: varchar\n          name: varchar\n" +
            "    mystery:\n      read:\n        path: m.csv\n        format: csv\n",
            null,
            ("joined.sql",
                "select o.id, c.name, o.id * 2 as twice from {{ source('raw', 'orders') }} o join {{ source('raw', 'custs') }} c using (cust)\n"),
            ("blind.sql", "select * from {{ source('raw', 'mystery') }}\n"),
            ("down.sql", "select id from {{ ref('joined') }}\n"));

        var result = await new PzHost().AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var manifest = result.Value!;
        var joined = manifest.Nodes.Single(n => n.Name == "joined");
        Assert.Equal(["id:BIGINT", "name:VARCHAR", "twice:BIGINT"], joined.OutputSchema!.Select(c => $"{c.Name}:{c.Type}"));
        Assert.All(joined.OutputSchema!, c => Assert.Null(c.Nullable));
        Assert.Equal(["id:BIGINT"], manifest.Nodes.Single(n => n.Name == "down").OutputSchema!.Select(c => $"{c.Name}:{c.Type}"));
        var source = manifest.Nodes.Single(n => n.Direction == "read" && n.Entity == "orders");
        Assert.Equal(["id", "cust"], source.OutputSchema!.Select(c => c.Name));
        var blind = manifest.Nodes.Single(n => n.Name == "blind");
        Assert.Null(blind.OutputSchema);
        Assert.Null(manifest.Nodes.Single(n => n.Direction == "read" && n.Entity == "mystery").OutputSchema);
        Assert.Contains(manifest.Notices!, n => n.Contains("'blind'", StringComparison.Ordinal)
            && n.Contains("raw.mystery has no columns: contract", StringComparison.Ordinal));
        Assert.DoesNotContain(manifest.Notices!, n => n.Contains("'joined'", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Schemas_stay_unbound_unless_asked_and_a_sql_error_is_reported_beside_the_manifest()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  entities:\n" +
            "    orders:\n      read:\n        path: o.csv\n        format: csv\n        columns:\n          id: bigint\n",
            null,
            ("bad.sql", "select nope from {{ source('raw', 'orders') }}\n"));

        var plain = await new PzHost().AnalyzeAsync(dir);
        Assert.True(plain.Ok);
        Assert.All(plain.Value!.Nodes, n => Assert.Null(n.OutputSchema));

        var bound = await new PzHost().AnalyzeAsync(dir, new AnalyzeOptions(BindSchemas: true));
        Assert.False(bound.Ok);
        Assert.Contains(bound.Errors, e => e.Code == Pz.Core.Validation.PzErrorCode.SqlDryCompile);
        Assert.NotNull(bound.Value);
        Assert.Null(bound.Value.Nodes.Single(n => n.Name == "bad").OutputSchema);
    }
}
