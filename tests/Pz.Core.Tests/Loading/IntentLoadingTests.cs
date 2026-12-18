using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using static Pz.Core.Tests.TestProjects;

namespace Pz.Core.Tests.Loading;

/// <summary>Intent -- <c>description</c>, <c>owner</c>, column notes and <c>pii</c> -- on pipeline sidecars,
/// connections and entities, and the rule that none of it is part of any NodeId.</summary>
public sealed class IntentLoadingTests : IDisposable
{
    private static readonly IReadOnlyDictionary<string, string> Env = new Dictionary<string, string>();
    private readonly string _root = Path.Combine(Path.GetTempPath(), "pz-intent-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Project(string connections, string? sidecar = null, string sql = "select 1 as id, 'x' as email",
        string? projectYml = null)
    {
        var dir = Path.Combine(_root, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), projectYml ?? "name: t\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        File.WriteAllText(Path.Combine(dir, "pipelines", "a.sql"), sql);
        if (sidecar is not null)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "a.yml"), "pipeline: a\n" + sidecar);
        }

        return dir;
    }

    private const string Lake = "lake:\n  connector: localfiles\n  root: out\n";

    private static IReadOnlyList<PzError> Errors(string dir) =>
        Assert.Throws<PzValidationException>(() => ProjectLoader.Load(dir, Env)).Errors;

    [Fact]
    public void A_sidecar_carries_description_owner_and_column_notes_next_to_redact()
    {
        var dir = Project(Lake,
            "description: Orders, cleaned\nowner: data-platform\ncolumns:\n" +
            "  - name: email\n    redact: true\n    pii: true\n    description: Customer email\n" +
            "  - name: id\n    description: Order id\n");

        var pipeline = Assert.Single(ProjectLoader.Load(dir, Env).Pipelines);

        Assert.Equal("Orders, cleaned", pipeline.Description);
        Assert.Equal("data-platform", pipeline.Owner);
        Assert.Equal(["email"], pipeline.RedactedColumns);
        Assert.Equal([("email", true, "Customer email"), ("id", false, "Order id")],
            pipeline.ColumnIntents.Select(c => (c.Name, c.Pii, c.Description)));
    }

    [Fact]
    public void A_sidecar_without_intent_loads_exactly_as_before()
    {
        var pipeline = Assert.Single(ProjectLoader.Load(Project(Lake, "materialization: view\n"), Env).Pipelines);

        Assert.Null(pipeline.Description);
        Assert.Null(pipeline.Owner);
        Assert.Empty(pipeline.ColumnIntents);
    }

    [Theory]
    [InlineData("description: ''\nowner: ''\n", "owner")]
    [InlineData("owner: 3\n", "plain text")]
    [InlineData("columns:\n  - { name: id, pii: yes-please }\n", "'pii' must be true or false")]
    [InlineData("columns:\n  - { name: id, descripton: x }\n", "did you mean 'description'")]
    [InlineData("columns:\n  - { name: id, type: bigint }\n", "only marks")]
    public void A_malformed_sidecar_intent_is_refused_and_named(string sidecar, string expected)
    {
        var errors = Errors(Project(Lake, sidecar));

        Assert.Contains(errors, e => e.Message.Contains(expected, StringComparison.Ordinal));
        Assert.All(errors, e => Assert.Equal("pipelines/configs/a.yml", e.File));
    }

    [Fact]
    public void A_description_over_the_limit_is_PZ0150_with_the_count()
    {
        var long2001 = new string('x', IntentRules.MaxDescriptionChars + 1);

        var error = Assert.Single(Errors(Project(Lake, $"description: {long2001}\n")),
            e => e.Code == PzErrorCode.IntentInvalid);

        Assert.Contains("2001", error.Message, StringComparison.Ordinal);
        Assert.NotNull(error.Range);
    }

    [Fact]
    public void A_connection_and_its_entities_carry_description_owner_and_columns()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  root: in\n  description: Files the vendor drops\n  owner: vendor-team\n" +
            "  entities:\n    orders:\n      description: One row per order\n      owner: sales\n" +
            "      columns:\n        - name: email\n          pii: true\n          description: Buyer\n" +
            "      read:\n        path: o.csv\n        format: csv\n");

        var raw = Assert.Single(ProjectLoader.Load(dir, Env).Connections);

        Assert.Equal(("Files the vendor drops", "vendor-team"), (raw.Description, raw.Owner));
        Assert.DoesNotContain("description", raw.Connection.Keys);
        Assert.DoesNotContain("owner", raw.Connection.Keys);
        var intent = raw.EntityIntents["orders"];
        Assert.Equal(("One row per order", "sales"), (intent.Description, intent.Owner));
        Assert.Equal(["email"], IntentRules.PiiColumns(raw, Assert.Single(raw.Datasets)));
    }

    [Fact]
    public void An_entity_with_only_intent_is_documentation_for_a_read_declared_at_the_call_site()
    {
        var dir = Project("raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      description: Documented only\n");

        var raw = Assert.Single(ProjectLoader.Load(dir, Env).Connections);

        Assert.Empty(raw.Datasets);
        Assert.Equal("Documented only", raw.EntityIntents["orders"].Description);
    }

    [Fact]
    public void An_unknown_entity_key_names_the_nearest_known_one()
    {
        var error = Assert.Single(Errors(Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      descripton: x\n      read: {}\n")),
            e => e.Code == PzErrorCode.YamlShape);

        Assert.Contains("did you mean 'description'", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Typed_entity_columns_are_documentation_not_a_contract_and_mixing_warns()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      columns:\n" +
            "        - { name: id, type: bigint }\n        - { name: email }\n      read:\n        path: o.csv\n");

        var project = ProjectLoader.Load(dir, Env);

        Assert.Null(Assert.Single(Assert.Single(project.Connections).Datasets).Columns);
        Assert.Contains(project.Warnings, w => w.Code == PzErrorCode.ColumnIntentMixedTyping);
    }

    [Fact]
    public void Untyped_columns_alone_do_not_warn()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      columns:\n" +
            "        - { name: id }\n        - { name: email }\n      read:\n        path: o.csv\n");

        Assert.DoesNotContain(ProjectLoader.Load(dir, Env).Warnings, w => w.Code == PzErrorCode.ColumnIntentMixedTyping);
    }

    [Fact]
    public void An_entity_column_outside_the_declared_contract_warns_with_the_nearest_name_and_a_rename_fix()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      columns:\n" +
            "        - { name: emial, pii: true }\n      read:\n        path: o.csv\n        columns:\n          id: bigint\n          email: varchar\n");

        var warning = Assert.Single(ProjectLoader.Load(dir, Env).Warnings, w => w.Code == PzErrorCode.ColumnIntentUnknownColumn);

        Assert.Contains("did you mean 'email'", warning.Message, StringComparison.Ordinal);
        var edit = Assert.Single(Assert.Single(warning.Fixes).Edits);
        Assert.Equal(("connections.yml", "email"), (edit.File, edit.NewText));
        Assert.NotNull(edit.Range);
    }

    [Fact]
    public void An_entity_column_with_no_declared_contract_is_not_checked()
    {
        var dir = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      columns:\n" +
            "        - { name: anything, pii: true }\n      read:\n        path: o.csv\n");

        Assert.DoesNotContain(ProjectLoader.Load(dir, Env).Warnings, w => w.Code == PzErrorCode.ColumnIntentUnknownColumn);
    }

    [Fact]
    public void A_contract_columns_long_form_takes_description_and_pii_without_changing_the_types()
    {
        var plain = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      read:\n        path: o.csv\n" +
            "        columns:\n          id: bigint\n          email: varchar\n");
        var documented = Project(
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    orders:\n      read:\n        path: o.csv\n" +
            "        columns:\n          id: { type: bigint, description: Key }\n          email: { type: varchar, pii: true }\n");

        var a = Assert.Single(Assert.Single(ProjectLoader.Load(plain, Env).Connections).Datasets);
        var b = Assert.Single(Assert.Single(ProjectLoader.Load(documented, Env).Connections).Datasets);

        Assert.Equal(a.Columns, b.Columns);
        Assert.Equal(a.Options, b.Options);
        Assert.Equal([("id", false, "Key"), ("email", true, null)], b.ColumnIntents.Select(c => (c.Name, c.Pii, c.Description)));
    }

    [Fact]
    public void Project_docs_block_is_read_and_its_intro_must_exist()
    {
        var ok = Project(Lake, projectYml: "name: t\nversion: 0.1.0\ndocs:\n  title: Orders\n  intro: intro.md\n");
        File.WriteAllText(Path.Combine(ok, "intro.md"), "# Hi\n");
        var missing = Project(Lake, projectYml: "name: t\nversion: 0.1.0\ndocs:\n  intro: nope.md\n");
        var escape = Project(Lake, projectYml: "name: t\nversion: 0.1.0\ndocs:\n  intro: ../x.md\n");

        Assert.Equal(new DocsConfig("Orders", "intro.md"), ProjectLoader.Load(ok, Env).Docs);
        Assert.Contains(Errors(missing), e => e.Code == PzErrorCode.IntentInvalid);
        Assert.Contains(Errors(escape), e => e.Code == PzErrorCode.IntentInvalid);
    }

    [Fact]
    public void Editing_intent_changes_no_node_id()
    {
        const string Entities =
            "raw:\n  connector: localfiles\n  root: in\n{0}  entities:\n    orders:\n{1}      read:\n        path: o.csv\n        format: csv\n" +
            "        columns:\n          id: {2}\n          email: {3}\n" + Lake;
        var sql = "select * from {{ source('raw', 'orders') }}";
        var bare = Project(string.Format(Entities, "", "", "bigint", "varchar"), "materialization: table\n", sql);
        var noted = Project(
            string.Format(Entities, "  description: A\n  owner: x\n",
                "      description: B\n      columns:\n        - { name: id, description: C, pii: true }\n", "{ type: bigint, description: D }",
                "{ type: varchar, pii: true }"),
            "materialization: table\ndescription: E\nowner: y\ncolumns:\n  - { name: id, pii: true, description: F }\n", sql);

        var first = Ids(bare);
        var second = Ids(noted);

        Assert.NotEmpty(first);
        Assert.Equal(first, second);
    }

    private static IReadOnlyList<string> Ids(string dir)
    {
        var project = ProjectLoader.Load(dir, Env);
        var dag = DagCompiler.Compile(project, Ctx(project));
        return [.. dag.Nodes.Select(n => n.Id.Value).Order(StringComparer.Ordinal)];
    }
}
