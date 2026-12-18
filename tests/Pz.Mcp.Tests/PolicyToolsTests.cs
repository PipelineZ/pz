using System.IO.Pipelines;
using System.Text.Json;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Pz.Host;
using Pz.Host.Policy;
using Pz.Mcp.Handlers;

namespace Pz.Mcp.Tests;

/// <summary>policy.yml through the MCP server: the server is always the agent actor, the flags stay the outer
/// ceiling, <c>pz_policy</c> reports the agent's rules, and a refusal is an envelope error with its code.</summary>
public sealed class PolicyToolsTests
{
    private static void Policy(TempProject p, string yaml) =>
        File.WriteAllText(Path.Combine(p.Dir, "policy.yml"), "version: 1\n" + yaml);

    private static async Task<McpClient> Connect(string dir, bool allowRun, bool allowData, PzHost? host = null)
    {
        Pipe c2s = new(), s2c = new();
        var server = McpServer.Create(
            new StreamServerTransport(c2s.Reader.AsStream(), s2c.Writer.AsStream()),
            PzMcpServer.CreateOptions(dir, host ?? new PzHost(), allowRun, allowData: allowData));
        _ = server.RunAsync();
        return await McpClient.CreateAsync(new StreamClientTransport(c2s.Writer.AsStream(), s2c.Reader.AsStream()));
    }

    private static JsonDocument Text(CallToolResult result) => JsonDocument.Parse(((TextContentBlock)result.Content[0]).Text);

    [Fact]
    public void Pz_policy_without_a_policy_file_says_nothing_is_restricted()
    {
        using var p = new TempProject();
        using var doc = JsonDocument.Parse(PolicyTools.Policy(p.Dir, new PzHost()));
        var result = doc.RootElement.GetProperty("result");
        Assert.False(result.GetProperty("present").GetBoolean());
        Assert.Equal("agent", result.GetProperty("actor").GetString());
        Assert.False(result.TryGetProperty("run", out _));
    }

    [Fact]
    public void Pz_policy_reports_the_agent_rules_of_the_hosts_environment()
    {
        using var p = new TempProject();
        Policy(p, """
            environments:
              prod:
                human:
                  run: real
                agent:
                  run: sandbox
                  connections: { read: ["raw"], write: [] }
                  approval: [replace]
                  hide_columns: ["orders.amount"]
                  budgets: { preview_rows: 5, max_rows_written: 100 }
            """);
        using var doc = JsonDocument.Parse(PolicyTools.Policy(p.Dir, new PzHost(new HostOptions { Environment = "prod" })));
        var result = doc.RootElement.GetProperty("result");
        Assert.True(result.GetProperty("present").GetBoolean());
        Assert.Equal("prod", result.GetProperty("environment").GetString());
        Assert.Equal("sandbox", result.GetProperty("run").GetString());
        Assert.Equal(0, result.GetProperty("connections").GetProperty("write").GetArrayLength());
        Assert.Equal("replace", result.GetProperty("approval")[0].GetString());
        Assert.Equal("orders.amount", result.GetProperty("hide_columns")[0].GetString());
        Assert.Equal(5, result.GetProperty("budgets").GetProperty("preview_rows").GetInt32());
        Assert.Equal(JsonValueKind.Null, result.GetProperty("budgets").GetProperty("max_bytes_written").ValueKind);
    }

    [Fact]
    public async Task Policy_cannot_add_a_tool_a_flag_withheld_and_pz_policy_is_always_there()
    {
        using var p = new TempProject();
        Policy(p, "environments:\n  default:\n    agent:\n      run: real\n");
        await using var client = await Connect(p.Dir, allowRun: false, allowData: false);
        var names = (await client.ListToolsAsync()).Select(t => t.Name).ToHashSet();

        Assert.Contains("pz_policy", names);
        Assert.DoesNotContain("pz_run", names);
        Assert.DoesNotContain("pz_retry", names);
        Assert.DoesNotContain("pz_preview", names);
        Assert.DoesNotContain("pz_staging_query", names);
    }

    [Fact]
    public async Task A_real_run_under_a_sandbox_only_policy_is_refused_PZ0621_and_a_sandbox_run_works()
    {
        using var p = new TempProject();
        Policy(p, "environments:\n  default:\n    agent:\n      run: sandbox\n");
        await using var client = await Connect(p.Dir, allowRun: true, allowData: false);

        using var refused = Text(await client.CallToolAsync("pz_run", new Dictionary<string, object?> { ["all"] = true }));
        Assert.False(refused.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0621", refused.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, "out")));

        using var sandbox = Text(await client.CallToolAsync(
            "pz_run", new Dictionary<string, object?> { ["all"] = true, ["sandbox"] = true, ["slice"] = 1 }));
        Assert.True(sandbox.RootElement.GetProperty("ok").GetBoolean());
    }

    [Fact]
    public async Task Pz_plan_publishes_the_effects_hash_and_pz_run_takes_it_as_approved_plan()
    {
        using var p = new TempProject();
        Policy(p, "environments:\n  default:\n    agent:\n      approval: [replace]\n");
        await using var client = await Connect(p.Dir, allowRun: true, allowData: false);

        using var plan = Text(await client.CallToolAsync("pz_plan", new Dictionary<string, object?>()));
        var hash = plan.RootElement.GetProperty("result").GetProperty("effects_hash").GetString()!;
        Assert.StartsWith("sha256:", hash, StringComparison.Ordinal);
        Assert.Equal("needs_approval", plan.RootElement.GetProperty("result").GetProperty("policy")[0].GetProperty("verdict").GetString());

        using var needs = Text(await client.CallToolAsync("pz_run", new Dictionary<string, object?> { ["all"] = true }));
        Assert.Equal("PZ0623", needs.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.Contains(hash, needs.RootElement.GetProperty("errors")[0].GetProperty("message").GetString(), StringComparison.Ordinal);

        using var wrong = Text(await client.CallToolAsync(
            "pz_run", new Dictionary<string, object?> { ["all"] = true, ["approved_plan"] = "sha256:00" }));
        Assert.Equal("PZ0625", wrong.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, "out")));

        // The agent computed the right hash itself; without a person's `pz approve` record that is not an approval.
        using var selfApproved = Text(await client.CallToolAsync(
            "pz_run", new Dictionary<string, object?> { ["all"] = true, ["approved_plan"] = hash }));
        Assert.Equal("PZ0627", selfApproved.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
        Assert.False(Directory.Exists(Path.Combine(p.Dir, "out")));
        Assert.False(Directory.Exists(ApprovalStore.DirectoryOf(p.Dir)));

        // What `pz approve <hash>` does, as a person in a shell.
        ApprovalStore.Write(p.Dir, hash, "human:test", null, TimeProvider.System, ApprovalStore.DefaultLifetime);

        using var ok = Text(await client.CallToolAsync(
            "pz_run", new Dictionary<string, object?> { ["all"] = true, ["approved_plan"] = hash }));
        Assert.True(ok.RootElement.GetProperty("ok").GetBoolean());
        Assert.True(Directory.Exists(Path.Combine(p.Dir, "out")));
    }

    [Fact]
    public void No_authored_path_can_point_a_connector_into_dot_pz_where_approvals_live()
    {
        using var p = new TempProject();
        foreach (var path in new[] { ".pz", ".pz/approvals", "./.pz/approvals/x", "data/../.pz/approvals" })
        {
            Assert.True(PathGuard.Escapes(p.Dir, path, StringComparison.Ordinal), path);
        }

        Assert.False(PathGuard.Escapes(p.Dir, "data/orders.csv", StringComparison.Ordinal));
        var errors = PathGuard.FindEscapes("localfiles", "out", new Dictionary<string, object?> { ["root"] = ".pz/approvals" }, p.Dir);
        Assert.Equal("PZ0606", Assert.Single(errors).Code);
    }

    [Fact]
    public async Task A_malformed_policy_is_an_error_envelope_never_allow_all()
    {
        using var p = new TempProject();
        Policy(p, "environments:\n  default:\n    agent:\n      run: whenever\n");
        await using var client = await Connect(p.Dir, allowRun: true, allowData: false);

        using var doc = Text(await client.CallToolAsync("pz_run", new Dictionary<string, object?> { ["all"] = true }));
        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        Assert.Equal("PZ0620", doc.RootElement.GetProperty("errors")[0].GetProperty("code").GetString());
    }
}
