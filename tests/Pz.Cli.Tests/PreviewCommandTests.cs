using System.Text.Json;
using Pz.Cli.Commands;

namespace Pz.Cli.Tests;

/// <summary>`pz preview` end to end against <see cref="PreviewFixture"/>: the JSON contract with PipelineX,
/// the run modes, every refusal code. See the "console-and-env-serialized" collection in
/// RestoreCommandTests.cs.</summary>
[Collection("console-and-env-serialized")]
public sealed class PreviewCommandTests : IDisposable
{
    internal const string Check = "check_stg_customers_not_null_id";
    internal const string Sink = "lake.customers_out";

    private readonly string _work =
        PreviewFixture.Write(Path.Combine(Path.GetTempPath(), "pz-preview-tests", Guid.NewGuid().ToString("N")));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    internal static (int Exit, string Stdout, string Stderr) Pz(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        try
        {
            var exit = CliApp.Build().Parse(args).Invoke();
            return (exit, stdout.ToString(), stderr.ToString());
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }
    }

    private string RunOnce(params string[] extra)
    {
        Assert.Equal(ExitCodes.Ok, Pz(["run", "--project", _work, .. extra]).Exit);
        return Path.GetFileName(PreviewFixture.LatestRunDir(_work));
    }

    private (int Exit, string Stdout, string Stderr) Preview(params string[] args) =>
        Pz(["preview", .. args, "--project", _work]);

    [Fact]
    public void Run_mode_json_matches_the_contract()
    {
        var runId = RunOnce();

        var (exit, stdout, _) = Preview("stg_customers", "--run", runId, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        using var doc = JsonDocument.Parse(stdout);
        var root = doc.RootElement;
        Assert.Equal(["node", "mode", "runId", "columns", "rows", "totalRows", "limit", "sliced"],
            root.EnumerateObject().Select(p => p.Name));
        Assert.Equal("stg_customers", root.GetProperty("node").GetString());
        Assert.Equal("run", root.GetProperty("mode").GetString());
        Assert.Equal(runId, root.GetProperty("runId").GetString());
        Assert.Equal(1500, root.GetProperty("totalRows").GetInt64());
        Assert.Equal(50, root.GetProperty("limit").GetInt32());
        Assert.False(root.GetProperty("sliced").GetBoolean());
        Assert.Equal(
            ["id/BIGINT/False", "email/VARCHAR/True", "contact/VARCHAR/True", "note/VARCHAR/False"],
            root.GetProperty("columns").EnumerateArray().Select(c =>
                $"{c.GetProperty("name").GetString()}/{c.GetProperty("type").GetString()}/{c.GetProperty("redacted").GetBoolean()}"));
        var rows = root.GetProperty("rows").EnumerateArray().ToList();
        Assert.Equal(50, rows.Count);
        Assert.All(rows, r =>
        {
            Assert.Equal(JsonValueKind.Number, r[0].ValueKind);
            // The source marks email: masked wherever it passes through, though this pipeline does not mark it.
            Assert.Equal("•••", r[1].GetString());
            Assert.Equal("•••", r[2].GetString());
        });
    }

    [Fact]
    public void A_run_read_inside_a_project_that_does_not_compile_now_is_refused_not_shown_unmasked()
    {
        var runId = RunOnce();
        File.WriteAllText(Path.Combine(_work, "pipelines", "zz_broken.sql"), "select * from {{ ref('no_such_pipeline') }}\n");

        var (exit, stdout, _) = Preview("stg_customers", "--run", runId, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("PZ0537", JsonDocument.Parse(stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
    }

    [Fact]
    public void An_agent_actor_is_masked_as_an_ai_reader_from_the_cli_too()
    {
        var runId = RunOnce();
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_customers.yml"),
            "pipeline: stg_customers\ncolumns:\n  - name: contact\n    redact: true\n  - name: note\n    pii: true\n" +
            "checks:\n  - not_null: [id]\n");

        var human = Preview("stg_customers", "--run", runId, "--json");
        var agent = Preview("stg_customers", "--run", runId, "--json", "--actor", "agent");

        Assert.Equal(ExitCodes.Ok, human.Exit);
        Assert.Equal(ExitCodes.Ok, agent.Exit);
        bool NoteMasked(string stdout) => JsonDocument.Parse(stdout).RootElement.GetProperty("rows").EnumerateArray()
            .All(r => r[3].GetString() == "•••");
        Assert.False(NoteMasked(human.Stdout));
        Assert.True(NoteMasked(agent.Stdout));
    }

    [Fact]
    public void A_run_directory_inside_a_project_is_masked_and_gated_by_that_project_too()
    {
        var runDir = Path.Combine(_work, ".pz", "runs", RunOnce());
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_customers.yml"),
            "pipeline: stg_customers\ncolumns:\n  - name: contact\n    redact: true\n  - name: note\n    redact: true\n" +
            "checks:\n  - not_null: [id]\n");

        // Spelled with `..` segments, the path still resolves to the same run and the same project.
        var dotted = Path.Combine(_work, "pipelines", "..", ".pz", "runs", "..", "runs", Path.GetFileName(runDir));
        foreach (var form in new[] { runDir, dotted })
        {
            var marked = Pz("preview", "stg_customers", "--run-dir", form, "--json");
            Assert.Equal(ExitCodes.Ok, marked.Exit);
            Assert.All(JsonDocument.Parse(marked.Stdout).RootElement.GetProperty("rows").EnumerateArray(),
                r => Assert.Equal("•••", r[3].GetString()));
        }

        File.WriteAllText(Path.Combine(_work, "pipelines", "zz_broken.sql"), "select * from {{ ref('no_such_pipeline') }}\n");
        var broken = Pz("preview", "stg_customers", "--run-dir", dotted, "--json");
        Assert.Equal(ExitCodes.ConfigError, broken.Exit);
        Assert.Equal("PZ0537", JsonDocument.Parse(broken.Stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
        Assert.DoesNotContain("--run-dir", broken.Stdout, StringComparison.Ordinal);
    }

    [SkippableFact]
    public void A_run_directory_reached_through_a_symlink_still_belongs_to_its_project()
    {
        Skip.If(OperatingSystem.IsWindows(), "creating a symlink needs a privilege Windows runners may not have");
        var runDir = Path.Combine(_work, ".pz", "runs", RunOnce());
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_customers.yml"),
            "pipeline: stg_customers\ncolumns:\n  - name: contact\n    redact: true\n  - name: note\n    redact: true\n" +
            "checks:\n  - not_null: [id]\n");

        // Reached through a symlink, the run still belongs to the project; a project that does not compile refuses it.
        var link = Path.Combine(Path.GetTempPath(), "pz-preview-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateSymbolicLink(link, runDir);
        try
        {
            var linked = Pz("preview", "stg_customers", "--run-dir", link, "--json");
            Assert.Equal(ExitCodes.Ok, linked.Exit);
            Assert.All(JsonDocument.Parse(linked.Stdout).RootElement.GetProperty("rows").EnumerateArray(),
                r => Assert.Equal("•••", r[3].GetString()));

            File.WriteAllText(Path.Combine(_work, "pipelines", "zz_broken.sql"), "select * from {{ ref('no_such_pipeline') }}\n");
            var (exit, stdout, _) = Pz("preview", "stg_customers", "--run-dir", link, "--json");
            Assert.Equal(ExitCodes.ConfigError, exit);
            var error = JsonDocument.Parse(stdout).RootElement.GetProperty("error");
            Assert.Equal("PZ0537", error.GetProperty("code").GetString());
            Assert.DoesNotContain("--run-dir", stdout, StringComparison.Ordinal);
        }
        finally
        {
            Directory.Delete(link);
        }
    }

    [Fact]
    public void A_run_directory_is_read_under_its_own_projects_policy_never_another_projects()
    {
        var runDir = Path.Combine(_work, ".pz", "runs", RunOnce());
        var other = PreviewFixture.Write(Path.Combine(Path.GetTempPath(), "pz-preview-tests", Guid.NewGuid().ToString("N")));
        try
        {
            var (exit, stdout, _) = Pz("preview", "stg_customers", "--run-dir", runDir, "--project", other, "--json");

            Assert.Equal(ExitCodes.ConfigError, exit);
            var error = JsonDocument.Parse(stdout).RootElement.GetProperty("error");
            Assert.Equal("PZ0537", error.GetProperty("code").GetString());
            Assert.Contains("belongs to project", error.GetProperty("message").GetString(), StringComparison.Ordinal);

            // With no --project, the owning project's policy applies: it hides note, so the run shows it masked.
            File.WriteAllText(Path.Combine(_work, "policy.yml"),
                "version: 1\nenvironments:\n  dev:\n    human:\n      hide_columns: [\"*.note\"]\n");
            var owned = Pz("preview", "stg_customers", "--run-dir", runDir, "--env", "dev", "--json");
            Assert.Equal(ExitCodes.Ok, owned.Exit);
            Assert.All(JsonDocument.Parse(owned.Stdout).RootElement.GetProperty("rows").EnumerateArray(),
                r => Assert.Equal("•••", r[3].GetString()));
        }
        finally
        {
            Directory.Delete(other, recursive: true);
        }
    }

    [Fact]
    public void An_agent_is_refused_a_run_directory_no_project_owns()
    {
        var runDir = Path.Combine(_work, ".pz", "runs", RunOnce());
        var copy = Path.Combine(Path.GetTempPath(), "pz-preview-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(copy);
        try
        {
            foreach (var file in Directory.EnumerateFiles(runDir))
            {
                File.Copy(file, Path.Combine(copy, Path.GetFileName(file)));
            }

            var (exit, stdout, _) = Pz("preview", "stg_customers", "--run-dir", copy, "--json", "--actor", "agent");

            Assert.Equal(ExitCodes.ConfigError, exit);
            Assert.Equal("PZ0537", JsonDocument.Parse(stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
        }
        finally
        {
            Directory.Delete(copy, recursive: true);
        }
    }

    private void MarkNotePii(string extra = "") => File.WriteAllText(
        Path.Combine(_work, "pipelines", "configs", "stg_customers.yml"),
        "pipeline: stg_customers\ncolumns:\n  - name: contact\n    redact: true\n  - name: note\n    pii: true\n" +
        "checks:\n  - not_null: [id]\n" + extra);

    [Fact]
    public void Validate_reads_unsaved_buffers_with_overlay_and_writes_nothing()
    {
        string Overlay(string sql)
        {
            var file = Path.Combine(_work, "..", Guid.NewGuid().ToString("N") + ".json");
            File.WriteAllText(file, JsonSerializer.Serialize(new
            {
                files = new[] { new { path = "pipelines/v_customers.sql", content = sql } },
            }));
            return file;
        }

        var clean = Pz("validate", "--project", _work, "--json", "--overlay", Overlay("select id, note from {{ ref('stg_customers') }}\n"));
        var broken = Pz("validate", "--project", _work, "--json", "--overlay", Overlay("select id from {{ ref('no_such_pipeline') }}\n"));

        Assert.Equal(ExitCodes.Ok, clean.Exit);
        Assert.NotEqual(ExitCodes.Ok, broken.Exit);
        Assert.Contains("no_such_pipeline", broken.Stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("PZ0619", clean.Stdout + broken.Stdout, StringComparison.Ordinal);
        Assert.False(File.Exists(Path.Combine(_work, ".pz", "target", "schemas.json")));
    }

    [Fact]
    public void Pz_profile_withholds_pii_from_an_agent()
    {
        MarkNotePii("profile: full\n");
        RunOnce();

        static JsonElement Note(string stdout) => JsonDocument.Parse(stdout).RootElement.GetProperty("profile")
            .GetProperty("columns").EnumerateArray().Single(c => c.GetProperty("name").GetString() == "note");
        var human = Pz("profile", "latest", "stg_customers", "--project", _work, "--json");
        var agent = Pz("profile", "latest", "stg_customers", "--project", _work, "--json", "--actor", "agent");

        Assert.Equal(ExitCodes.Ok, human.Exit);
        Assert.Equal(ExitCodes.Ok, agent.Exit);
        static bool Has(JsonElement c, string field) =>
            c.TryGetProperty(field, out var v) && v.ValueKind is not JsonValueKind.Null;
        Assert.False(Has(Note(human.Stdout), "withheld"));
        Assert.True(Has(Note(human.Stdout), "max"));
        Assert.True(Has(Note(agent.Stdout), "withheld"));
        Assert.False(Has(Note(agent.Stdout), "max"));
    }

    [Fact]
    public void Pz_profile_gives_an_agent_counts_only_when_a_renamed_copy_of_a_marked_column_carries_no_mark()
    {
        // contact is lower(email): the source marks email, nothing marks contact.
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "stg_customers.yml"),
            "pipeline: stg_customers\nprofile: full\n");
        RunOnce();

        static JsonElement Root(string stdout) => JsonDocument.Parse(stdout).RootElement;
        static JsonElement Contact(string stdout) => Root(stdout).GetProperty("profile").GetProperty("columns")
            .EnumerateArray().Single(c => c.GetProperty("name").GetString() == "contact");
        var agent = Pz("profile", "latest", "stg_customers", "--project", _work, "--json", "--actor", "agent");

        Assert.Equal(ExitCodes.Ok, agent.Exit);
        Assert.True(Root(agent.Stdout).TryGetProperty("counts_only", out var countsOnly) && countsOnly.GetBoolean(), agent.Stdout);
        Assert.False(Contact(agent.Stdout).TryGetProperty("max", out var max) && max.ValueKind is not JsonValueKind.Null);
        Assert.DoesNotContain("@example.com", agent.Stdout, StringComparison.Ordinal);
    }

    [Fact]
    public void Pz_staging_query_refuses_an_agent_before_any_sql_while_a_column_is_marked()
    {
        var runId = RunOnce();

        var human = Pz("staging", "query", "--run", runId, "--sql", "select note from staging.stg_customers",
            "--project", _work, "--json");
        var agent = Pz("staging", "query", "--run", runId, "--sql", "select cast(note || 'x' as integer) from staging.stg_customers",
            "--project", _work, "--json", "--actor", "agent");

        Assert.Equal(ExitCodes.Ok, human.Exit);
        Assert.Equal(ExitCodes.ConfigError, agent.Exit);
        Assert.Equal("PZ0612", JsonDocument.Parse(agent.Stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
    }

    [Fact]
    public void Source_node_redacts_its_contract_marks()
    {
        var runId = RunOnce();

        var (exit, stdout, _) = Preview(PreviewFixture.Source, "--run", runId, "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        using var doc = JsonDocument.Parse(stdout);
        var email = doc.RootElement.GetProperty("columns").EnumerateArray()
            .Select((c, i) => (c.GetProperty("name").GetString(), i)).Single(c => c.Item1 == "email").i;
        Assert.All(doc.RootElement.GetProperty("rows").EnumerateArray(), r => Assert.Equal("•••", r[email].GetString()));
    }

    [Fact]
    public void View_pipeline_is_previewable_from_a_run() =>
        Assert.Equal(ExitCodes.Ok, Preview("v_customers", "--run", RunOnce(), "--json").Exit);

    [Theory]
    [InlineData("eph_customers")]
    [InlineData(Check)]
    [InlineData(Sink)]
    public void Ephemeral_check_and_sink_are_PZ0538_exit_2(string node)
    {
        var (exit, stdout, _) = Preview(node, "--run", RunOnce(), "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("PZ0538", JsonDocument.Parse(stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
    }

    [Fact]
    public void Run_dir_needs_no_project_files()
    {
        var runDir = Path.Combine(_work, ".pz", "runs", RunOnce());
        var copy = Path.Combine(Path.GetTempPath(), "pz-preview-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(copy);
        try
        {
            foreach (var file in Directory.EnumerateFiles(runDir))
            {
                File.Copy(file, Path.Combine(copy, Path.GetFileName(file)));
            }

            Directory.Delete(_work, recursive: true);

            var (exit, stdout, _) = Pz("preview", "stg_customers", "--run-dir", copy, "--json");

            Assert.Equal(ExitCodes.Ok, exit);
            var root = JsonDocument.Parse(stdout).RootElement;
            Assert.Equal(JsonValueKind.Null, root.GetProperty("runId").ValueKind);
            Assert.Equal(50, root.GetProperty("rows").GetArrayLength());
            // The source marks email: the run's index carries that mark, so it stays masked where it passes through.
            Assert.All(root.GetProperty("rows").EnumerateArray(), r => Assert.Equal("•••", r[1].GetString()));
        }
        finally
        {
            Directory.Delete(copy, recursive: true);
        }
    }

    [Fact]
    public void Missing_run_is_PZ0537_json_error_object()
    {
        var (exit, stdout, _) = Preview("stg_customers", "--run", "nope", "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        var root = JsonDocument.Parse(stdout).RootElement;
        Assert.Equal(["error"], root.EnumerateObject().Select(p => p.Name));
        Assert.Equal("PZ0537", root.GetProperty("error").GetProperty("code").GetString());
        Assert.False(string.IsNullOrEmpty(root.GetProperty("error").GetProperty("message").GetString()));
    }

    [Fact]
    public void Node_that_did_not_run_is_PZ0537()
    {
        var runId = RunOnce("--select", PreviewFixture.Source);

        var (exit, stdout, _) = Preview("stg_customers", "--run", runId, "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("PZ0537", JsonDocument.Parse(stdout).RootElement.GetProperty("error").GetProperty("code").GetString());
    }

    [Theory]
    [InlineData("stg_customers")]
    [InlineData("stg_customers", "--run", "r", "--fresh")]
    [InlineData("stg_customers", "--run", "r", "--run-dir", "/tmp")]
    [InlineData("stg_customers", "--run", "r", "--limit", "0")]
    [InlineData("stg_customers", "--run", "r", "--limit", "501")]
    [InlineData("stg_customers", "--run", "r", "--slice", "5")]
    [InlineData("stg_customers", "--fresh", "--slice", "0")]
    [InlineData("stg_customers", "--fresh", "--slice", "100001")]
    [InlineData("stg_customers", "--run", "r", "--vars", "{}")]
    [InlineData("stg_customers", "--run", "../x")]
    [InlineData("stg_customers", "--run", "a/b")]
    public void Invalid_options_are_PZ0539(params string[] args)
    {
        var (exit, _, stderr) = Preview(args);

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Contains("PZ0539", stderr, StringComparison.Ordinal);
    }

    [Fact]
    public void Text_mode_prints_a_table()
    {
        var (exit, stdout, _) = Preview("stg_customers", "--run", RunOnce());

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("contact", stdout, StringComparison.Ordinal);
        Assert.Contains("•••", stdout, StringComparison.Ordinal);
        Assert.Contains("50 of 1500 rows", stdout, StringComparison.Ordinal);
    }

    [Fact]
    public void Unicode_is_not_escaped_in_json()
    {
        var (_, stdout, _) = Preview("stg_customers", "--run", RunOnce(), "--json");

        Assert.Contains("\"•••\"", stdout, StringComparison.Ordinal);
        Assert.DoesNotContain("\\u2022", stdout, StringComparison.OrdinalIgnoreCase);
    }

    // -- --fresh (no prior pz run in these tests) ------------------------------------------------------

    private static string ErrorCode(string stdout) =>
        JsonDocument.Parse(stdout).RootElement.GetProperty("error").GetProperty("code").GetString()!;

    [Fact]
    public void Fresh_json_matches_the_contract()
    {
        var (exit, stdout, stderr) = Preview("stg_customers", "--fresh", "--json");

        Assert.True(exit == ExitCodes.Ok, stderr + stdout);
        var root = JsonDocument.Parse(stdout).RootElement;
        Assert.Equal("fresh", root.GetProperty("mode").GetString());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("runId").ValueKind);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("totalRows").ValueKind);
        Assert.True(root.GetProperty("sliced").GetBoolean());
        Assert.Equal(50, root.GetProperty("limit").GetInt32());
        var rows = root.GetProperty("rows").EnumerateArray().ToList();
        Assert.Equal(50, rows.Count);
        Assert.All(rows, r => Assert.Equal("•••", r[2].GetString()));
    }

    [Fact]
    public void Fresh_slice_caps_every_source_read()
    {
        var (exit, stdout, _) = Preview("stg_customers", "--fresh", "--slice", "100", "--limit", "500", "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Equal(100, JsonDocument.Parse(stdout).RootElement.GetProperty("rows").GetArrayLength());
    }

    [Fact]
    public void Fresh_previews_an_ephemeral_pipeline()
    {
        var (exit, stdout, stderr) = Preview("eph_customers", "--fresh", "--json");

        Assert.True(exit == ExitCodes.Ok, stderr + stdout);
        var rows = JsonDocument.Parse(stdout).RootElement.GetProperty("rows").EnumerateArray().ToList();
        Assert.NotEmpty(rows);
        Assert.All(rows, r => Assert.Equal(0, r[0].GetInt64() % 2));
    }

    [Theory]
    [InlineData(Check)]
    [InlineData(Sink)]
    public void Fresh_sink_or_check_is_PZ0538(string node)
    {
        var (exit, stdout, _) = Preview(node, "--fresh", "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("PZ0538", ErrorCode(stdout));
    }

    [Fact]
    public void Fresh_unknown_node_is_SelectorNoMatch_exit_2()
    {
        var (exit, stdout, _) = Preview("nope", "--fresh", "--json");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("PZ0210", ErrorCode(stdout));
    }

    [Fact]
    public void Fresh_leaves_no_trace_in_the_project()
    {
        Assert.Equal(ExitCodes.Ok, Preview("stg_customers", "--fresh", "--json").Exit);

        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "runs")));
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "state")));
        Assert.False(Directory.Exists(Path.Combine(_work, "out")));
    }

    [Fact]
    public void Fresh_ignores_the_state_url()
    {
        var before = Environment.GetEnvironmentVariable("PZ_STATE_URL");
        Environment.SetEnvironmentVariable("PZ_STATE_URL", "http://127.0.0.1:1/");
        try
        {
            Assert.Equal(ExitCodes.Ok, Preview("stg_customers", "--fresh", "--json").Exit);
        }
        finally
        {
            Environment.SetEnvironmentVariable("PZ_STATE_URL", before);
        }
    }

    [Fact]
    public void Fresh_node_failure_is_exit_1_with_the_nodes_code()
    {
        File.Delete(Path.Combine(_work, "data", "customers.csv"));

        var (exit, stdout, _) = Preview("stg_customers", "--fresh", "--json");

        Assert.Equal(ExitCodes.NodeFailures, exit);
        var code = ErrorCode(stdout);
        Assert.StartsWith("PZ", code, StringComparison.Ordinal);
        Assert.DoesNotContain(code, new[] { "PZ0537", "PZ0538", "PZ0539" });
    }

    [Fact]
    public void Fresh_json_stdout_is_one_object_even_with_notes()
    {
        var (exit, stdout, _) = Preview("stg_customers", "--fresh", "--json");

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.DoesNotContain('\n', stdout.Trim());
        using var doc = JsonDocument.Parse(stdout);
        Assert.Equal(JsonValueKind.Object, doc.RootElement.ValueKind);
    }
}
