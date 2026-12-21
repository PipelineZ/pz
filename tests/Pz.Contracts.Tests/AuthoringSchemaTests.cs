using System.Collections;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Json.Schema;
using Pz.Contracts;
using Pz.Core.Loading;

namespace Pz.Contracts.Tests;

/// <summary>The schemas editors use for project YAML (project, connections, pipeline_config, policy) never drift from
/// the loaders: every section the loader is strict about lists exactly the loader's keys, and every shipped template
/// validates.</summary>
public sealed class AuthoringSchemaTests
{
    private static readonly string[] Authoring = ["project", "connections", "pipeline_config", "policy"];

    private static JsonObject Schema(string name) => JsonNode.Parse(ContractSchemas.Get(name))!.AsObject();

    /// <summary>A private key list of a loader, read by reflection so the loader keeps it private.</summary>
    private static string[] LoaderKeys(Type type, string field)
    {
        var value = type.GetField(field, BindingFlags.NonPublic | BindingFlags.Static)?.GetValue(null)
            ?? throw new InvalidOperationException($"{type.Name}.{field} not found: the drift test needs updating");
        return [.. ((IEnumerable)value).Cast<string>()];
    }

    private static Type Core(string name) => typeof(ProjectLoader).Assembly.GetType(name, throwOnError: true)!;

    private static JsonObject At(JsonObject schema, params string[] path)
    {
        JsonNode node = schema;
        foreach (var step in path)
        {
            node = node[step] ?? throw new InvalidOperationException($"no {string.Join("/", path)} in the schema");
        }

        return node.AsObject();
    }

    private static string[] Properties(JsonObject section) =>
        [.. section["properties"]!.AsObject().Select(p => p.Key).Order(StringComparer.Ordinal)];

    public static TheoryData<string, string[], string, string> StrictSections()
    {
        return new()
        {
            { "project", [], "Pz.Core.Loading.ProjectLoader", "KnownProjectKeys" },
            { "project", ["properties", "engine"], "Pz.Core.Loading.ProjectLoader", "KnownEngineKeys" },
            { "project", ["properties", "engine", "properties", "duckdb"], "Pz.Core.Loading.ProjectLoader", "KnownDuckDbKeys" },
            { "project", ["properties", "profile"], "Pz.Core.Loading.ProjectLoader", "ProfileSettingsKeys" },
            { "connections", ["$defs", "profile", "anyOf", "2"], "Pz.Core.Loading.ProjectLoader", "ProfileKeys" },
            { "pipeline_config", [], "Pz.Core.Loading.ProjectLoader", "KnownSidecarKeys" },
            { "policy", [], "Pz.Core.Policy.PolicyLoader", "TopKeys" },
            { "policy", ["$defs", "environment"], "Pz.Core.Policy.PolicyLoader", "EnvironmentKeys" },
            { "policy", ["$defs", "rules"], "Pz.Core.Policy.PolicyLoader", "RuleKeys" },
            { "policy", ["$defs", "rules", "properties", "connections"], "Pz.Core.Policy.PolicyLoader", "ConnectionKeys" },
            { "policy", ["$defs", "rules", "properties", "budgets"], "Pz.Core.Policy.PolicyLoader", "BudgetKeys" },
        };
    }

    [Theory]
    [MemberData(nameof(StrictSections))]
    public void A_strict_section_lists_exactly_the_loaders_keys(string schema, string[] path, string loader, string field)
    {
        var section = Resolve(Schema(schema), path);

        Assert.Equal(LoaderKeys(Core(loader), field).Order(StringComparer.Ordinal), Properties(section));
        Assert.False(section["additionalProperties"]?.GetValue<bool>() ?? true, "a strict section refuses unknown keys");
    }

    private static JsonObject Resolve(JsonObject schema, string[] path)
    {
        JsonNode node = schema;
        foreach (var step in path)
        {
            node = node is JsonArray array ? array[int.Parse(step, System.Globalization.CultureInfo.InvariantCulture)]! : node[step]!;
        }

        return node.AsObject();
    }

    [Fact]
    public void The_connection_and_entity_keys_pz_owns_are_all_described()
    {
        var schema = Schema("connections");
        var connectionsLoader = Core("Pz.Core.Loading.ConnectionsLoader");

        var reserved = (string[])connectionsLoader.GetField("ReservedKeys", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;
        Assert.Equal(reserved.Order(StringComparer.Ordinal), Properties(At(schema, "$defs", "connection")));

        string[] entityKeys = [.. LoaderKeys(connectionsLoader, "Directions"), .. LoaderKeys(connectionsLoader, "EntityIntentKeys")];
        Assert.Equal(entityKeys.Order(StringComparer.Ordinal), Properties(At(schema, "$defs", "entity")));
    }

    [Fact]
    public void Typed_var_keys_and_types_match_the_loader()
    {
        var typedVar = At(Schema("project"), "$defs", "typedVar");
        var longForm = (HashSet<string>)typeof(TypedVars).GetField("LongFormKeys", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;

        Assert.Equal(longForm.Order(StringComparer.Ordinal), Properties(typedVar));
        Assert.Equal(Pz.Core.Model.VarTypes.All, typedVar["properties"]!["type"]!["enum"]!.AsArray().Select(t => t!.GetValue<string>()));
    }

    [Fact]
    public void Every_authoring_schema_loads()
    {
        foreach (var name in Authoring)
        {
            Assert.NotNull(Compiled(name));
        }
    }

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Lazy<JsonSchema>> Cache = new();

    /// <summary>Each schema is built once: the schema registry keeps every <c>$id</c> it has seen.</summary>
    private static JsonSchema Compiled(string name) =>
        Cache.GetOrAdd(name, n => new Lazy<JsonSchema>(() => JsonSchema.FromText(ContractSchemas.Get(n)))).Value;

    public static TheoryData<string, string> TemplateFiles()
    {
        var templates = Path.Combine(RepoRoot(), "templates");
        var data = new TheoryData<string, string>();
        foreach (var dir in Directory.EnumerateDirectories(templates).Order(StringComparer.Ordinal))
        {
            foreach (var (file, schema) in new[] { ("project.yml", "project"), ("connections.yml", "connections"), ("policy.yml", "policy") })
            {
                if (File.Exists(Path.Combine(dir, file)))
                {
                    data.Add(Path.GetRelativePath(templates, Path.Combine(dir, file)), schema);
                }
            }

            var configs = Path.Combine(dir, "pipelines", "configs");
            if (Directory.Exists(configs))
            {
                foreach (var config in Directory.EnumerateFiles(configs, "*.yml").Order(StringComparer.Ordinal))
                {
                    data.Add(Path.GetRelativePath(templates, config), "pipeline_config");
                }
            }
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(TemplateFiles))]
    public void Every_template_file_validates_and_names_its_schema(string file, string schema)
    {
        var path = Path.Combine(RepoRoot(), "templates", file);
        var instance = ToJson(YamlMapper.LoadFile(path, file));

        var result = Compiled(schema)
            .Evaluate(instance, new EvaluationOptions { OutputFormat = OutputFormat.List });

        Assert.True(result.IsValid, string.Join("; ", (result.Details ?? []).Where(d => d.Errors is not null)
            .SelectMany(d => d.Errors!.Select(e => $"{d.InstanceLocation}: {e.Value}"))));
        Assert.StartsWith($"# yaml-language-server: $schema=https://pipelinez.dev/schemas/{schema}/v1.json",
            File.ReadAllText(path), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("project", "name: p\nengine:\n  thread: 2\n")]
    [InlineData("project", "name: p\nvars:\n  n:\n    type: integer\n")]
    [InlineData("pipeline_config", "pipeline: p\nchecks:\n  - not_null: [id]\n    unique: [id]\n")]
    [InlineData("pipeline_config", "pipeline: p\nchecks:\n  - not_null: { columns: [id], severity: fatal }\n")]
    [InlineData("pipeline_config", "pipeline: p\nchecks:\n  - row_count: { min: 1, blocks: always }\n")]
    [InlineData("connections", "crm:\n  connector: postgres\n  entities:\n    orders:\n      reed: {}\n")]
    [InlineData("connections", "crm:\n  connector: postgres\n  entities:\n    orders:\n      read:\n        sync: { mode: incremental }\n")]
    [InlineData("policy", "version: 1\nenvironments:\n  prod:\n    agent:\n      run: everything\n")]
    public void A_mistake_the_loader_refuses_the_schema_flags(string schema, string yaml)
    {
        Assert.False(Validate(schema, yaml).IsValid);
    }

    [Theory]
    [InlineData("project", "name: p\nvars:\n  n:\n    type: integer\n    default: 10\n    options: [10, 20]\n  plain: { type: high, default: 3 }\nengine:\n  check_blocks: sink\n")]
    [InlineData("pipeline_config", "pipeline: p\nchecks:\n  - not_null: { columns: [id], severity: warn }\n  - accepted_values: { column: s, values: [a], blocks: sink }\n  - freshness: { column: t, max_age: 24h }\n")]
    [InlineData("connections", "crm:\n  connector: postgres\n  host: ${PGHOST}\n  entities:\n    dbo.orders:\n      read:\n        sync: { mode: incremental, cursor: updated_at }\n        some_connector_option: 1\n      write:\n        strategy: merge\n        keys: [id]\n")]
    [InlineData("policy", "version: 1\nenvironments:\n  prod:\n    agent:\n      run: sandbox\n      hide_columns: [\"*.email\"]\n      budgets: { max_bytes_written: 2GiB }\n")]
    public void A_file_the_loader_accepts_validates(string schema, string yaml)
    {
        var result = Validate(schema, yaml);
        Assert.True(result.IsValid, string.Join("; ", (result.Details ?? []).Where(d => d.Errors is not null)
            .SelectMany(d => d.Errors!.Select(e => $"{d.InstanceLocation}: {e.Value}"))));
    }

    private static EvaluationResults Validate(string schema, string yaml)
    {
        var path = Path.Combine(Path.GetTempPath(), $"pz-authoring-schema-{Guid.NewGuid():N}.yml");
        File.WriteAllText(path, yaml);
        try
        {
            return Compiled(schema)
                .Evaluate(ToJson(YamlMapper.LoadFile(path, "test.yml")), new EvaluationOptions { OutputFormat = OutputFormat.List });
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static JsonNode? ToJsonNode(object? value) => value switch
    {
        null => null,
        string s => JsonValue.Create(s),
        bool b => JsonValue.Create(b),
        long l => JsonValue.Create(l),
        int i => JsonValue.Create(i),
        double d => JsonValue.Create(d),
        Dictionary<string, object?> map => new JsonObject(map.Select(kv => KeyValuePair.Create(kv.Key, ToJsonNode(kv.Value)))),
        List<object?> list => new JsonArray([.. list.Select(ToJsonNode)]),
        _ => JsonValue.Create(value.ToString()),
    };

    private static JsonElement ToJson(Dictionary<string, object?> yaml) =>
        JsonSerializer.SerializeToElement(ToJsonNode(yaml));

    private static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("Pz.slnx not found above the test directory");
    }
}
