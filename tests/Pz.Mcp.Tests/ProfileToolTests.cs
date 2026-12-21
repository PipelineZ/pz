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
