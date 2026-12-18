using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using static Pz.Core.Tests.TestProjects;

namespace Pz.Core.Tests.Loading;

/// <summary>The <c>profile:</c> declaration on every surface it can be written on (an entity's <c>read:</c> block, a
/// <c>source()</c> keyword argument, a pipeline sidecar, project.yml), and that it is never part of a node's identity.</summary>
public class ProfileDeclarationTests
{
    private static PzProject Load(string connections, string project = "name: t\nversion: \"1\"\n",
        string? sidecar = null, IReadOnlyDictionary<string, string>? env = null)
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-profile-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(dir, "project.yml"), project);
        File.WriteAllText(Path.Combine(dir, "connections.yml"), connections);
        File.WriteAllText(Path.Combine(dir, "pipelines", "stg.sql"), "select * from {{ source('crm', 'orders') }}");
        if (sidecar is not null)
        {
            File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "stg.yml"), sidecar);
        }

        try
        {
            return ProjectLoader.Load(dir, env ?? new Dictionary<string, string>());
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    private static string Entity(string readBody) => $"""
        crm:
          connector: localfiles
          root: /data
          entities:
            orders:
              read:
                {readBody}
        """;

    private static IReadOnlyList<PzError> Errors(Action load) => Assert.Throws<PzValidationException>(load).Errors;

    [Theory]
    [InlineData("profile: true", ProfileMode.Basic)]
    [InlineData("profile: basic", ProfileMode.Basic)]
    [InlineData("profile: full", ProfileMode.Full)]
    [InlineData("profile: false", ProfileMode.Off)]
    public void An_entity_read_profile_has_scalar_forms(string line, ProfileMode expected)
    {
        var spec = Load(Entity(line)).Connections.Single().Datasets.Single().Profile;

        Assert.Equal(expected, spec!.Mode);
    }

    [Fact]
    public void An_entity_read_profile_mapping_carries_every_option_and_is_not_a_connector_option()
    {
        var dataset = Load(Entity("profile: { mode: full, exclude: [notes], top_k: 5, top_k_max_distinct: 20, sample: 1000 }"))
            .Connections.Single().Datasets.Single();

        var spec = dataset.Profile!;
        Assert.Equal(ProfileMode.Full, spec.Mode);
        Assert.Equal(["notes"], spec.Exclude!);
        Assert.Equal(5, spec.TopK);
        Assert.Equal(20, spec.TopKMaxDistinct);
        Assert.Equal(1000, spec.Sample);
        Assert.DoesNotContain("profile", dataset.Options.Keys);
    }

    [Fact]
    public void No_declaration_is_no_profile()
    {
        Assert.Null(Load(Entity("format: csv")).Connections.Single().Datasets.Single().Profile);
    }

    [Fact]
    public void An_unknown_profile_key_names_the_nearest_one()
    {
        var error = Assert.Single(Errors(() => Load(Entity("profile: { mode: full, top_kk: 5 }"))),
            e => e.Code == PzErrorCode.ProfileConfigInvalid);

        Assert.Contains("top_kk", error.Message, StringComparison.Ordinal);
        Assert.Contains("top_k", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("profile: sometimes")]
    [InlineData("profile: { mode: off }")]
    [InlineData("profile: { top_k: 21 }")]
    [InlineData("profile: { sample: 0 }")]
    [InlineData("profile: { columns: [a], exclude: [b] }")]
    [InlineData("profile: { columns: a }")]
    public void A_malformed_profile_is_PZ0369(string line)
    {
        Assert.Contains(Errors(() => Load(Entity(line))), e => e.Code == PzErrorCode.ProfileConfigInvalid);
    }

    [Fact]
    public void A_sidecar_profile_is_read_and_is_not_an_unknown_key()
    {
        var project = Load(Entity("format: csv"), sidecar: "pipeline: stg\nprofile: full\n");

        Assert.Equal(ProfileMode.Full, project.Pipelines.Single().Profile!.Mode);
    }

    [Fact]
    public void Project_settings_default_to_opted_out_with_the_documented_bounds()
    {
        var settings = Load(Entity("format: csv")).Profile;

        Assert.Equal(ProfileMode.Off, settings.Default);
        Assert.Equal(TimeSpan.FromSeconds(30), settings.EffectiveTimeout);
        Assert.Equal(100_000_000, settings.EffectiveMaxRows);
        Assert.Null(settings.Resolve(null));
    }

    [Fact]
    public void Project_yml_profile_opts_every_node_in_and_a_node_can_opt_out()
    {
        var settings = Load(Entity("format: csv"), "name: t\nversion: \"1\"\nprofile: { default: basic, timeout: 2m, max_rows: 5000 }\n")
            .Profile;

        Assert.Equal(ProfileMode.Basic, settings.Resolve(null)!.Mode);
        Assert.Equal(ProfileMode.Full, settings.Resolve(ProfileSpec.Of(ProfileMode.Full))!.Mode);
        Assert.Null(settings.Resolve(ProfileSpec.Of(ProfileMode.Off)));
        Assert.Equal(TimeSpan.FromMinutes(2), settings.EffectiveTimeout);
        Assert.Equal(5000, settings.EffectiveMaxRows);
    }

    [Fact]
    public void The_environment_switch_turns_every_profile_off()
    {
        var settings = Load(Entity("profile: full"), "name: t\nversion: \"1\"\nprofile: { default: full }\n",
            env: new Dictionary<string, string> { ["PZ_PROFILE"] = "off" }).Profile;

        Assert.True(settings.Disabled);
        Assert.Null(settings.Resolve(ProfileSpec.Of(ProfileMode.Full)));
    }

    [Theory]
    [InlineData("profile: { default: sometimes }")]
    [InlineData("profile: { timeout: soon }")]
    [InlineData("profile: { max_rows: 0 }")]
    [InlineData("profile: { dafault: basic }")]
    [InlineData("profile: basic")]
    public void A_malformed_project_profile_block_is_PZ0369(string block)
    {
        Assert.Contains(Errors(() => Load(Entity("format: csv"), $"name: t\nversion: \"1\"\n{block}\n")),
            e => e.Code == PzErrorCode.ProfileConfigInvalid);
    }

    [Fact]
    public void A_source_call_kwarg_declares_the_profile_without_changing_the_node_id()
    {
        SourceDatasetDef Compile(string call)
        {
            var project = Project([Pipe("stg", $"select * from {call}")], sources: [Crm()]);
            return Assert.IsType<SourceDatasetDef>(Assert.Single(
                DagCompiler.Compile(project, Ctx(project)).Nodes, n => n.Kind == NodeKind.SourceLoad).Definition);
        }

        var plain = Compile("{{ source('crm', 'orders', format: 'csv') }}");
        var profiled = Compile("{{ source('crm', 'orders', format: 'csv', profile: 'full') }}");

        Assert.Null(plain.Dataset.Profile);
        Assert.Equal(ProfileMode.Full, profiled.Dataset.Profile!.Mode);
        Assert.DoesNotContain("profile", profiled.Dataset.Options.Keys);

        NodeId IdOf(string call)
        {
            var project = Project([Pipe("stg", $"select * from {call}")], sources: [Crm()]);
            return Assert.Single(DagCompiler.Compile(project, Ctx(project)).Nodes, n => n.Kind == NodeKind.SourceLoad).Id;
        }

        Assert.Equal(IdOf("{{ source('crm', 'orders', format: 'csv') }}"),
            IdOf("{{ source('crm', 'orders', format: 'csv', profile: 'full') }}"));
    }

    [Fact]
    public void Declaring_the_profile_on_both_surfaces_is_refused()
    {
        var yaml = new DatasetDef("orders",
            new Dictionary<string, object?> { ["path"] = "orders.csv", ["format"] = "csv" }, null)
        {
            Profile = ProfileSpec.Of(ProfileMode.Basic),
        };
        var connection = new ConnectionDef("crm", "localfiles", new Dictionary<string, object?> { ["root"] = "/data" },
            [yaml], "connections.yml");
        var project = Project([Pipe("stg", "select * from {{ source('crm', 'orders', profile: 'full') }}")],
            sources: [connection]);

        var ex = Assert.Throws<PzValidationException>(() => DagCompiler.Compile(project, Ctx(project)));

        Assert.Contains(ex.Errors, e => e.Code == PzErrorCode.WriteSurfaceSplit);
    }
}
