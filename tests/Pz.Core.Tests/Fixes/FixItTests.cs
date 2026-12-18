using Pz.Core.Validation;

namespace Pz.Core.Tests.Fixes;

/// <summary>Each fix-it is a pure function over file text: the tests apply its edits to a project on disk,
/// re-check the project, and expect the error to be gone.</summary>
public class FixItTests
{
    private const string Plain = "crm:\n  connector: localfiles\n  root: /data\n";

    private static string Pipeline(params string[] lines) => string.Join("\n", lines) + "\n";

    // ---- positions ----

    [Fact]
    public void Yaml_positions_cover_key_and_value_and_skip_aliases()
    {
        var path = Path.Combine(Path.GetTempPath(), $"pz-pos-{Guid.NewGuid():N}.yml");
        File.WriteAllText(path, "name: t\nbase: &x\n  k: 1\ncopy: *x\n");
        try
        {
            var yaml = Pz.Core.Loading.YamlMapper.LoadFile(path, "p.yml");
            var key = Pz.Core.Loading.YamlPositions.KeyRange(yaml, "name");
            Assert.Equal(new PzSpan(new PzPosition(1, 1), new PzPosition(1, 5)), key);
            var value = Pz.Core.Loading.YamlPositions.ValueRange(yaml, "name");
            Assert.Equal(new PzSpan(new PzPosition(1, 7), new PzPosition(1, 8)), value);
            Assert.NotNull(Pz.Core.Loading.YamlPositions.KeyRange((Dictionary<string, object?>)yaml["base"]!, "k"));
            Assert.Null(Pz.Core.Loading.YamlPositions.KeyRange((Dictionary<string, object?>)yaml["copy"]!, "k"));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void Yaml_positions_are_utf16_columns_after_a_bom_and_crlf()
    {
        var path = Path.Combine(Path.GetTempPath(), $"pz-pos-{Guid.NewGuid():N}.yml");
        File.WriteAllText(path, "a: 1\r\nzz: \"é\"\r\nnext: 2\r\n", new System.Text.UTF8Encoding(true));
        try
        {
            var yaml = Pz.Core.Loading.YamlMapper.LoadFile(path, "p.yml");
            Assert.Equal(new PzSpan(new PzPosition(3, 1), new PzPosition(3, 5)),
                Pz.Core.Loading.YamlPositions.KeyRange(yaml, "next"));
            Assert.Equal(new PzSpan(new PzPosition(2, 5), new PzPosition(2, 8)),
                Pz.Core.Loading.YamlPositions.ValueRange(yaml, "zz"));
        }
        finally
        {
            File.Delete(path);
        }
    }

    // ---- split source()/sink() call ----

    [Theory]
    [InlineData("\n")]
    [InlineData("\r\n")]
    public void A_split_call_is_put_on_one_line(string eol)
    {
        using var p = new FixProject(Plain, ("pipelines/a.sql",
            $"select * from {{{{ source('crm',{eol}    'orders',{eol}    partitions: 4{eol}) }}}}{eol}"));
        var error = p.Error(PzErrorCode.TemplateError);
        Assert.NotNull(error.Range);

        p.Apply(FixProject.Fix(error, "one line"));

        Assert.Equal($"select * from {{{{ source('crm', 'orders', partitions: 4) }}}}{eol}", p.Read("pipelines/a.sql"));
        Assert.DoesNotContain(p.Check().Errors, e => e.Code == PzErrorCode.TemplateError);
    }

    [Fact]
    public void Two_line_call_and_both_calls_of_a_file_are_fixed_together()
    {
        using var p = new FixProject(Plain + "lake:\n  connector: localfiles\n  root: /out\n", ("pipelines/a.sql",
            "insert into {{ sink('lake',\n  'out') }}\nselect * from {{ source('crm',\n 'orders') }}\n"));

        p.Apply(FixProject.Fix(p.Error(PzErrorCode.TemplateError), "one line"));

        Assert.Equal("insert into {{ sink('lake', 'out') }}\nselect * from {{ source('crm', 'orders') }}\n",
            p.Read("pipelines/a.sql"));
        Assert.Empty(p.Check().Errors);
    }

    [Fact]
    public void A_string_with_a_line_break_or_a_comment_gets_no_fix()
    {
        using var inString = new FixProject(Plain, ("pipelines/a.sql",
            "select * from {{ source('crm', 'ord\ners') }}\n"));
        Assert.All(inString.Check().Errors, e => Assert.Empty(e.Fixes));

        using var comment = new FixProject(Plain, ("pipelines/a.sql",
            "select * from {{ source('crm', # which table\n 'orders') }}\n"));
        Assert.Empty(comment.Error(PzErrorCode.TemplateError).Fixes);
    }

    // ---- near-miss keys ----

    [Fact]
    public void A_misspelled_project_key_is_renamed()
    {
        using var p = new FixProject(Plain);
        p.Write("project.yml", "name: t\nversio: \"1\"\n");
        var error = Assert.Single(p.Check().Errors, e => e.Params.ContainsKey("suggestion"));
        Assert.Equal("version", error.Params["suggestion"]);

        p.Apply(FixProject.Fix(error, "Rename `versio` to `version`"));

        Assert.Empty(p.Check().Errors);
    }

    [Fact]
    public void A_misspelled_connection_key_is_renamed()
    {
        using var p = new FixProject(Plain + "  retry:\n    max_attemps: 3\n");
        var error = p.Error(PzErrorCode.RetryConfigInvalid);

        p.Apply(FixProject.Fix(error, "Rename `max_attemps` to `max_attempts`"));

        Assert.Empty(p.Check().Errors);
    }

    [Fact]
    public void A_misspelled_sidecar_key_is_renamed()
    {
        using var p = new FixProject(Plain, ("pipelines/a.sql", "select 1 as id\n"));
        p.Write("pipelines/configs/a.yml", "pipeline: a\ntagz: [x]\n");
        var error = Assert.Single(p.Check().Errors, e => e.Params.ContainsKey("suggestion"));

        p.Apply(FixProject.Fix(error, "Rename `tagz` to `tags`"));

        Assert.Empty(p.Check().Errors);
    }

    [Fact]
    public void A_misspelled_kwarg_warning_carries_the_rename()
    {
        using var p = new FixProject(Plain, ("pipelines/a.sql",
            "select * from {{ source('crm', 'orders', partitons: 4) }}\n"));
        var warning = Assert.Single(p.Check().Warnings, w => w.Fixes.Count > 0);
        Assert.Equal("partitions", warning.Params["suggestion"]);

        p.Apply(Assert.Single(warning.Fixes));

        Assert.Equal("select * from {{ source('crm', 'orders', partitions: 4) }}\n", p.Read("pipelines/a.sql"));
        Assert.DoesNotContain(p.Check().Warnings, w => w.Fixes.Count > 0);
    }

    // ---- PZ0341 ----

    private const string WriteBoth =
        "lake:\n  connector: localfiles\n  root: /out\n  entities:\n    out:\n      write:\n" +
        "        # the merge key\n        strategy: merge\n        keys: [id]\n";

    private const string Writer =
        "insert into {{ sink('lake', 'out', strategy: 'merge', keys: ['id']) }}\nselect 1 as id\n";

    [Fact]
    public void Both_write_surfaces_offer_either_direction_and_each_compiles_to_the_same_dag()
    {
        using var keepBlock = new FixProject(WriteBoth, ("pipelines/a.sql", Writer));
        using var keepCall = new FixProject(WriteBoth, ("pipelines/a.sql", Writer));
        var error = keepBlock.Error(PzErrorCode.WriteSurfaceSplit);
        Assert.Equal(2, error.Fixes.Count);
        Assert.NotNull(error.Range);
        Assert.Single(error.Related);

        keepBlock.Apply(FixProject.Fix(error, "Keep the `write:` block"));
        keepCall.Apply(FixProject.Fix(keepCall.Error(PzErrorCode.WriteSurfaceSplit), "drop the `write:` block"));

        Assert.Equal("insert into {{ sink('lake', 'out') }}\nselect 1 as id\n", keepBlock.Read("pipelines/a.sql"));
        Assert.DoesNotContain("write:", keepCall.Read("connections.yml"));
        Assert.Empty(keepBlock.Check().Errors);
        Assert.Empty(keepCall.Check().Errors);
        Assert.Equal(keepBlock.NodeIds(), keepCall.NodeIds());
    }

    [Fact]
    public void Dropping_a_block_carries_the_options_the_call_does_not_state()
    {
        using var p = new FixProject(WriteBoth, ("pipelines/a.sql",
            "insert into {{ sink('lake', 'out', strategy: 'merge') }}\nselect 1 as id\n"));

        p.Apply(FixProject.Fix(p.Error(PzErrorCode.WriteSurfaceSplit), "drop the `write:` block"));

        Assert.Equal("insert into {{ sink('lake', 'out', strategy: 'merge', keys: ['id']) }}\nselect 1 as id\n",
            p.Read("pipelines/a.sql"));
        Assert.Empty(p.Check().Errors);
    }

    [Fact]
    public void A_value_with_no_one_line_literal_leaves_only_the_keep_the_block_fix()
    {
        using var p = new FixProject(
            "lake:\n  connector: localfiles\n  root: /out\n  entities:\n    out:\n      write:\n" +
            "        strategy: merge\n        keys: [id]\n        note: \"it's\"\n",
            ("pipelines/a.sql", Writer));

        var fix = Assert.Single(p.Error(PzErrorCode.WriteSurfaceSplit).Fixes);

        Assert.Contains("Keep the `write:` block", fix.Title, StringComparison.Ordinal);
    }

    [Fact]
    public void Both_read_surfaces_are_fixed_in_either_direction()
    {
        const string connections =
            "crm:\n  connector: localfiles\n  root: /data\n  entities:\n    orders:\n      read:\n" +
            "        partitions: 4\n";
        const string reader = "select * from {{ source('crm', 'orders', partitions: 4) }}\n";
        using var keepBlock = new FixProject(connections, ("pipelines/a.sql", reader));
        using var keepCall = new FixProject(connections, ("pipelines/a.sql", reader));

        keepBlock.Apply(FixProject.Fix(keepBlock.Error(PzErrorCode.WriteSurfaceSplit), "Keep the `read:` block"));
        keepCall.Apply(FixProject.Fix(keepCall.Error(PzErrorCode.WriteSurfaceSplit), "drop the `read:` block"));

        Assert.Equal("select * from {{ source('crm', 'orders') }}\n", keepBlock.Read("pipelines/a.sql"));
        Assert.Empty(keepBlock.Check().Errors);
        Assert.Empty(keepCall.Check().Errors);
        Assert.Equal(keepBlock.NodeIds(), keepCall.NodeIds());
    }

    // ---- PZ0214 ----

    private static string AppendYaml(string indent) =>
        "crm:\n  connector: localfiles\n  root: /data\n  entities:\n    orders:\n      read:\n" +
        "        columns: { id: bigint, updated_at: timestamp }\n        sync: { mode: incremental, cursor: updated_at }\n" +
        "lake:\n  connector: localfiles\n  root: /out\n  entities:\n    out:\n      write:\n" +
        $"{indent}strategy: append\n";

    private const string Feeder = "insert into {{ sink('lake', 'out') }}\nselect * from {{ source('crm', 'orders') }}\n";

    [Theory]
    [InlineData("        ")]
    [InlineData("          ")]
    public void Append_without_consent_in_a_write_block_accepts_duplicates(string indent)
    {
        using var accept = new FixProject(AppendYaml(indent), ("pipelines/a.sql", Feeder));
        var error = accept.Error(PzErrorCode.IncrementalAppendUnacknowledged);
        Assert.Single(error.Fixes);

        accept.Apply(FixProject.Fix(error, "duplicates: accept"));

        Assert.Contains($"{indent}strategy: append\n{indent}duplicates: accept\n", accept.Read("connections.yml"));
        Assert.Empty(accept.Check().Errors);
    }

    [Fact]
    public void Append_without_consent_at_the_call_site_adds_the_kwarg()
    {
        const string crm =
            "crm:\n  connector: localfiles\n  root: /data\n  entities:\n    orders:\n      read:\n" +
            "        columns: { id: bigint, updated_at: timestamp }\n        sync: { mode: incremental, cursor: updated_at }\n" +
            "lake:\n  connector: localfiles\n  root: /out\n";
        const string call =
            "insert into {{ sink('lake', 'out') }}\nselect * from {{ source('crm', 'orders') }}\n";
        using var accept = new FixProject(crm, ("pipelines/a.sql", call));
        var error = accept.Error(PzErrorCode.IncrementalAppendUnacknowledged);

        accept.Apply(FixProject.Fix(error, "duplicates: accept"));

        Assert.Contains("sink('lake', 'out', duplicates: 'accept')", accept.Read("pipelines/a.sql"));
        Assert.Empty(accept.Check().Errors);
    }

    [Fact]
    public void Switching_to_merge_is_not_offered_without_declared_keys()
    {
        const string crm =
            "crm:\n  connector: localfiles\n  root: /data\n  entities:\n    orders:\n      read:\n" +
            "        columns: { id: bigint, updated_at: timestamp }\n        sync: { mode: incremental, cursor: updated_at }\n" +
            "lake:\n  connector: localfiles\n  root: /out\n";
        using var p = new FixProject(crm, ("pipelines/a.sql", Feeder));

        var fix = Assert.Single(p.Error(PzErrorCode.IncrementalAppendUnacknowledged).Fixes);

        Assert.Contains("duplicates: accept", fix.Title, StringComparison.Ordinal);
    }

    // ---- PZ0349 ----

    [Fact]
    public void A_source_read_twice_is_read_once_in_a_staging_pipeline_and_ref_d()
    {
        using var p = new FixProject(Plain,
            ("pipelines/a.sql", "select id from {{ source('crm', 'orders') }}\n"),
            ("pipelines/b.sql", "select count(*) as n from {{ source('crm', 'orders') }}\n"));
        var error = p.Error(PzErrorCode.SourceReadByMultiplePipelines);
        Assert.Equal(2, error.Related.Count);

        p.Apply(Assert.Single(error.Fixes));

        Assert.Equal("select id from {{ ref('stg_crm_orders') }}\n", p.Read("pipelines/a.sql"));
        Assert.Equal("select * from {{ source('crm', 'orders') }}\n", p.Read("pipelines/stg_crm_orders.sql"));
        var dag = p.Check();
        Assert.Empty(dag.Errors);
        Assert.Single(dag.Dag!.Nodes, n => n.Kind == Pz.Core.Dag.NodeKind.SourceLoad);
    }

    [Fact]
    public void A_shared_source_read_with_options_gets_no_fix()
    {
        using var p = new FixProject(Plain,
            ("pipelines/a.sql", "select id from {{ source('crm', 'orders', partitions: 2) }}\n"),
            ("pipelines/b.sql", "select 1 from {{ source('crm', 'orders') }}\n"));

        Assert.Empty(p.Error(PzErrorCode.SourceReadByMultiplePipelines).Fixes);
    }
}
