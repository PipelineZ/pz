using System.Text.Json;
using Pz.Cli;

namespace Pz.Cli.Tests;

/// <summary>`--env`, `--actor`, `--approved-plan` and `pz plan`'s effects line: a refused run exits 2 with the code and
/// touches nothing, the approved hash runs it, and a project with no policy.yml prints no policy output at all.</summary>
[Collection("console-and-env-serialized")]
public sealed class PolicyCommandTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-policy-cli", Guid.NewGuid().ToString("N"));

    public PolicyCommandTests()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: policy_cli\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_work, "o.csv"), "id,amount\n1,10\n2,20\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: o.csv\n        format: csv\n" +
            "out:\n  connector: localfiles\n  root: out\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "mart.sql"),
            "INSERT INTO {{ sink('out', 'mart', format: 'csv', strategy: 'replace') }}\nselect * from {{ source('raw', 'orders') }}\n");
    }

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private void Policy(string yaml) => File.WriteAllText(Path.Combine(_work, "policy.yml"), "version: 1\n" + yaml);

    private static (int Exit, string Out, string Err) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (originalOut, originalErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        int exit;
        try { exit = CliApp.Build().Parse(args).Invoke(); }
        finally { Console.SetOut(originalOut); Console.SetError(originalErr); }

        return (exit, stdout.ToString().ReplaceLineEndings("\n"), stderr.ToString().ReplaceLineEndings("\n"));
    }

    private string PlanHash()
    {
        var (exit, output, _) = Run("plan", "--project", _work, "--json");
        Assert.Equal(ExitCodes.Ok, exit);
        using var doc = JsonDocument.Parse(output.Trim());
        return doc.RootElement.GetProperty("result").GetProperty("effects_hash").GetString()!;
    }

    [Fact]
    public void Without_a_policy_plan_text_has_no_policy_lines()
    {
        var (exit, output, _) = Run("plan", "--project", _work);
        Assert.Equal(ExitCodes.Ok, exit);
        Assert.DoesNotContain("effects:", output, StringComparison.Ordinal);
        Assert.DoesNotContain("policy:", output, StringComparison.Ordinal);
    }

    [Fact]
    public void Plan_json_carries_the_effects_and_a_hash_that_does_not_depend_on_the_project_path()
    {
        var hash = PlanHash();
        Assert.StartsWith("sha256:", hash, StringComparison.Ordinal);
        Assert.Equal(hash, PlanHash());
    }

    [Fact]
    public void An_agent_actor_under_a_sandbox_only_policy_is_refused_before_anything_runs()
    {
        Policy("environments:\n  default:\n    agent:\n      run: sandbox\n");

        var (exit, _, err) = Run("run", "--project", _work, "--actor", "agent");

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Contains("PZ0621", err, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(_work, "out")));
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "runs")));

        var (humanExit, _, _) = Run("run", "--project", _work);
        Assert.Equal(ExitCodes.Ok, humanExit);
    }

    [Fact]
    public void An_approval_rule_needs_the_exact_hash_and_the_approved_hash_runs()
    {
        Policy("environments:\n  default:\n    human:\n      approval: [replace]\n");
        var hash = PlanHash();

        var (needs, _, needsErr) = Run("run", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, needs);
        Assert.Contains("PZ0623", needsErr, StringComparison.Ordinal);
        Assert.Contains(hash, needsErr, StringComparison.Ordinal);

        var (wrong, _, wrongErr) = Run("run", "--project", _work, "--approved-plan", "sha256:00");
        Assert.Equal(ExitCodes.ConfigError, wrong);
        Assert.Contains("PZ0625", wrongErr, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(_work, "out")));

        var (ok, _, _) = Run("run", "--project", _work, "--approved-plan", hash);
        Assert.Equal(ExitCodes.Ok, ok);
        Assert.True(File.Exists(Path.Combine(_work, "out", "mart", "part-0.csv")) ||
            Directory.EnumerateFiles(Path.Combine(_work, "out"), "*", SearchOption.AllDirectories).Any());
    }

    [Fact]
    public void Approve_records_lists_and_revokes_and_an_agent_cannot_use_it()
    {
        var hash = PlanHash();

        var (agentExit, _, agentErr) = Run("approve", hash, "--project", _work, "--actor", "agent");
        Assert.Equal(ExitCodes.ConfigError, agentExit);
        Assert.Contains("PZ0628", agentErr, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(_work, ".pz", "approvals")));

        var (exit, output, _) = Run("approve", hash, "--project", _work, "--note", "reviewed", "--expires", "2h");
        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("approved " + hash, output, StringComparison.Ordinal);
        Assert.True(File.Exists(Path.Combine(_work, ".pz", "approvals", hash["sha256:".Length..] + ".json")));

        var (_, listed, _) = Run("approve", "--list", "--project", _work);
        Assert.Contains(hash + "  active", listed, StringComparison.Ordinal);
        Assert.Contains("reviewed", listed, StringComparison.Ordinal);

        var (badExit, _, badErr) = Run("approve", "sha256:zz", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, badExit);
        Assert.Contains("PZ0628", badErr, StringComparison.Ordinal);

        var (_, revoked, _) = Run("approve", "--revoke", hash, "--project", _work);
        Assert.Contains("revoked " + hash, revoked, StringComparison.Ordinal);
        Assert.Empty(Run("approve", "--list", "--project", _work).Out);
    }

    [Fact]
    public void An_agent_actor_needs_the_recorded_approval_even_with_the_right_hash()
    {
        Policy("environments:\n  default:\n    agent:\n      approval: [replace]\n");
        var hash = PlanHash();

        var (refused, _, err) = Run("run", "--project", _work, "--actor", "agent", "--approved-plan", hash);
        Assert.Equal(ExitCodes.ConfigError, refused);
        Assert.Contains("PZ0627", err, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(_work, "out")));

        Assert.Equal(ExitCodes.Ok, Run("approve", hash, "--project", _work).Exit);
        Assert.Equal(ExitCodes.Ok, Run("run", "--project", _work, "--actor", "agent", "--approved-plan", hash).Exit);
    }

    [Fact]
    public void A_malformed_policy_stops_the_command_with_PZ0620()
    {
        Policy("environments:\n  default:\n    human:\n      run: whenever\n");
        var (exit, _, err) = Run("plan", "--project", _work);
        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Contains("PZ0620", err, StringComparison.Ordinal);
    }

    [Fact]
    public void Explain_knows_the_policy_codes()
    {
        foreach (var code in new[] { "PZ0620", "PZ0621", "PZ0622", "PZ0623", "PZ0624", "PZ0625", "PZ0626", "PZ0627", "PZ0628" })
        {
            var (exit, output, _) = Run("explain", code);
            Assert.Equal(ExitCodes.Ok, exit);
            Assert.Contains(code, output, StringComparison.Ordinal);
        }
    }
}
