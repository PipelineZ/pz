using System.Text.Json;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>pz_profile over the real wiring and a real finished run of <see cref="TempProject"/>.</summary>
public class ProfileToolTests
{
    private static Pz.Host.PzHost Services() => new();

    private static async Task RunProjectAsync(TempProject p)
    {
        var doc = JsonDocument.Parse(await ExecutionTools.RunAsync(
            p.Dir, ["orders_out"], false, false, Services(), CancellationToken.None));
        Assert.Equal("success", doc.RootElement.GetProperty("result").GetProperty("status").GetString());
    }

    private static Task<string> Profile(TempProject p, string node, string? runId = null, string? column = null, int? history = null) =>
        DataTools.ProfileAsync(p.Dir, node, runId, column, history, Services(), CancellationToken.None);

    private static void Sidecar(TempProject p, string body)
    {
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "stg_orders.yml"), "pipeline: stg_orders\n" + body);
    }

    [Fact]
    public async Task A_full_profile_is_returned_in_the_envelope()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\n");
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        Assert.Equal("stg_orders", result.GetProperty("node").GetString());
        Assert.False(result.GetProperty("recomputed").GetBoolean());
        var profile = result.GetProperty("profile");
        Assert.Equal("full", profile.GetProperty("mode").GetString());
        Assert.Equal(2, profile.GetProperty("rowCount").GetInt64());
        var id = profile.GetProperty("columns")[0];
        Assert.Equal("id", id.GetProperty("name").GetString());
        Assert.Equal("1", id.GetProperty("min").GetString());
        Assert.Equal("2", id.GetProperty("max").GetString());
        Assert.False(result.TryGetProperty("counts_only", out _));
    }

    [Fact]
    public async Task A_run_with_a_withheld_column_is_answered_with_counts_only()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\ncolumns:\n  - name: amount\n    redact: true\n");
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        Assert.True(result.GetProperty("counts_only").GetBoolean());
        foreach (var column in result.GetProperty("profile").GetProperty("columns").EnumerateArray())
        {
            Assert.False(column.TryGetProperty("min", out _));
            Assert.False(column.TryGetProperty("max", out _));
            Assert.False(column.TryGetProperty("topK", out _));
            Assert.Equal("redacted", column.GetProperty("withheld").GetString());
        }
    }

    [Fact]
    public async Task A_project_that_does_not_compile_now_is_answered_with_counts_only()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\n");
        await RunProjectAsync(p);
        p.WritePipeline("broken", "select * from {{ ref('no_such_pipeline') }}\n");

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        Assert.True(result.GetProperty("counts_only").GetBoolean());
        Assert.All(result.GetProperty("profile").GetProperty("columns").EnumerateArray(),
            c => Assert.False(c.TryGetProperty("min", out _)));
    }

    [Fact]
    public async Task A_column_marked_pii_when_the_run_compiled_stays_withheld_after_the_mark_is_removed()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\ncolumns:\n  - name: amount\n    pii: true\n");
        await RunProjectAsync(p);
        Sidecar(p, "profile: full\n");

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        var amount = result.GetProperty("profile").GetProperty("columns").EnumerateArray()
            .Single(c => c.GetProperty("name").GetString() == "amount");
        Assert.False(amount.TryGetProperty("min", out _));
        Assert.False(amount.TryGetProperty("max", out _));
        Assert.Equal("redacted", amount.GetProperty("withheld").GetString());
    }

    [Fact]
    public async Task A_column_marked_pii_only_on_the_source_stays_withheld_downstream_after_the_mark_is_removed()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\n");
        var connections = Path.Combine(p.Dir, "connections.yml");
        var saved = File.ReadAllText(connections);
        File.WriteAllText(connections, saved.Replace(
            "    orders:\n      read:", "    orders:\n      columns:\n        - name: amount\n          pii: true\n      read:", StringComparison.Ordinal));
        Assert.Contains("pii: true", File.ReadAllText(connections), StringComparison.Ordinal);
        await RunProjectAsync(p);
        File.WriteAllText(connections, saved);

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        var amount = result.GetProperty("profile").GetProperty("columns").EnumerateArray()
            .Single(c => c.GetProperty("name").GetString() == "amount");
        Assert.False(amount.TryGetProperty("min", out _));
        Assert.Equal("redacted", amount.GetProperty("withheld").GetString());
    }

    [Fact]
    public async Task A_column_redacted_only_on_an_ephemeral_upstream_is_never_recorded_with_its_values()
    {
        using var p = new TempProject();
        p.WritePipeline("base", "select id, amount from {{ source('raw', 'orders') }}\n");
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "base.yml"),
            "pipeline: base\nmaterialization: ephemeral\ncolumns:\n  - name: amount\n    redact: true\n");
        p.WritePipeline("stg_orders", "select id, amount from {{ ref('base') }}\n");
        Sidecar(p, "profile: full\n");
        await RunProjectAsync(p);

        var recorded = Directory.EnumerateFiles(Path.Combine(p.Dir, ".pz"), "run_results.json", SearchOption.AllDirectories)
            .Select(File.ReadAllText).Single();
        var node = JsonDocument.Parse(recorded).RootElement.GetProperty("nodes").EnumerateArray()
            .Single(n => n.GetProperty("name").GetString() == "stg_orders");
        var amount = node.GetProperty("profile").GetProperty("columns").EnumerateArray()
            .Single(c => c.GetProperty("name").GetString() == "amount");
        Assert.False(amount.TryGetProperty("min", out _));
        Assert.Equal("redacted", amount.GetProperty("withheld").GetString());
    }

    [Fact]
    public async Task A_profile_that_recorded_no_marks_is_answered_with_counts_only()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: full\n");
        await RunProjectAsync(p);
        // As a run before pz 0.30.0 wrote it: no `marked` on the profile.
        foreach (var file in Directory.EnumerateFiles(Path.Combine(p.Dir, ".pz"), "run_results.json", SearchOption.AllDirectories))
        {
            var root = System.Text.Json.Nodes.JsonNode.Parse(File.ReadAllText(file))!;
            foreach (var node in root["nodes"]!.AsArray())
            {
                (node!["profile"] as System.Text.Json.Nodes.JsonObject)?.Remove("marked");
            }

            File.WriteAllText(file, root.ToJsonString());
        }

        var result = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("result");

        Assert.True(result.GetProperty("counts_only").GetBoolean());
    }

    [Fact]
    public async Task A_node_no_longer_in_the_project_is_answered_with_counts_only()
    {
        using var p = new TempProject();
        p.WritePipeline("extra", "select id, amount from {{ ref('stg_orders') }}\n");
        Directory.CreateDirectory(Path.Combine(p.Dir, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "extra.yml"), "pipeline: extra\nprofile: full\n");
        var runJson = await ExecutionTools.RunAsync(p.Dir, ["orders_out", "extra"], false, false, Services(), CancellationToken.None);
        Assert.True(JsonDocument.Parse(runJson).RootElement.TryGetProperty("result", out var run), runJson);
        Assert.Equal("success", run.GetProperty("status").GetString());
        File.Delete(Path.Combine(p.Dir, "pipelines", "extra.sql"));
        File.Delete(Path.Combine(p.Dir, "pipelines", "configs", "extra.yml"));

        var json = await Profile(p, "extra");
        Assert.True(JsonDocument.Parse(json).RootElement.TryGetProperty("result", out var result), json);

        Assert.True(result.GetProperty("counts_only").GetBoolean());
    }

    [Theory]
    [InlineData("select id, amount, amount as spend from {{ ref('stg_orders') }}\n")]
    [InlineData("select id, amount as spend from {{ ref('stg_orders') }}\n")]
    public async Task A_renamed_copy_of_a_pii_column_is_answered_with_counts_only(string sql)
    {
        using var p = new TempProject();
        Sidecar(p, "columns:\n  - name: amount\n    pii: true\n");
        p.WritePipeline("spend", sql);
        File.WriteAllText(Path.Combine(p.Dir, "pipelines", "configs", "spend.yml"), "pipeline: spend\nprofile: full\n");
        var runJson = await ExecutionTools.RunAsync(p.Dir, ["orders_out", "spend"], false, false, Services(), CancellationToken.None);
        Assert.True(JsonDocument.Parse(runJson).RootElement.TryGetProperty("result", out var run), runJson);
        Assert.Equal("success", run.GetProperty("status").GetString());

        var json = await Profile(p, "spend");
        var result = JsonDocument.Parse(json).RootElement.GetProperty("result");

        Assert.True(result.GetProperty("counts_only").GetBoolean(), json);
        var spend = result.GetProperty("profile").GetProperty("columns").EnumerateArray()
            .Single(c => c.GetProperty("name").GetString() == "spend");
        Assert.False(spend.TryGetProperty("max", out var max) && max.ValueKind is not JsonValueKind.Null, json);
        Assert.DoesNotContain("\"20\"", json, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_column_narrows_the_answer()
    {
        using var p = new TempProject();
        Sidecar(p, "profile: true\n");
        await RunProjectAsync(p);

        var result = JsonDocument.Parse(await Profile(p, "stg_orders", column: "amount", history: 3)).RootElement.GetProperty("result");

        Assert.Equal("amount", result.GetProperty("column").GetString());
        Assert.Equal(1, result.GetProperty("profile").GetProperty("columns").GetArrayLength());
        Assert.Equal(0, result.GetProperty("history").GetArrayLength());
    }

    [Fact]
    public async Task A_node_that_did_not_opt_in_is_PZ0370_with_a_next_step()
    {
        using var p = new TempProject();
        await RunProjectAsync(p);

        var error = JsonDocument.Parse(await Profile(p, "stg_orders")).RootElement.GetProperty("errors")[0];

        Assert.Equal("PZ0370", error.GetProperty("code").GetString());
        Assert.Contains("profile", error.GetProperty("next_step").GetString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("../escape")]
    [InlineData("a/b")]
    public async Task A_run_id_that_is_not_a_plain_name_is_refused(string runId)
    {
        using var p = new TempProject();

        var root = JsonDocument.Parse(await Profile(p, "stg_orders", runId)).RootElement;

        Assert.False(root.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0370", root.GetProperty("errors")[0].GetProperty("code").GetString());
    }
}
