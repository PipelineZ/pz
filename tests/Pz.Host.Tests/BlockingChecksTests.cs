using Pz.Diagnostics.Rendering;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

/// <summary><c>blocks: sink</c> holds every sink write downstream of a failing check; <c>severity: warn</c> reports
/// violations on a check that succeeds, masked like a failing check's message.</summary>
public sealed class BlockingChecksTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-blocking-checks-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Sample(string stgOrdersConfig, string? projectExtra = null)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        var from = Path.Combine(AppContext.BaseDirectory, "TemplatesSample");
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(dir, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }

        File.WriteAllText(Path.Combine(dir, "pipelines", "configs", "stg_orders.yml"), stgOrdersConfig);
        if (projectExtra is not null)
        {
            // The sample's project.yml already has an engine: block; a second one would be a duplicate key.
            var project = Path.Combine(dir, "project.yml");
            var text = File.ReadAllText(project);
            File.WriteAllText(project, projectExtra.StartsWith("\nengine:\n", StringComparison.Ordinal)
                ? text.Replace("engine:\n", projectExtra[1..], StringComparison.Ordinal)
                : text + projectExtra);
        }

        return dir;
    }

    private static async Task<(HostResult<RunOutcome> Result, string Events, string RunResults)> RunAsync(string dir)
    {
        var events = new StringWriter();
        var opened = new PzHost().Open(dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        await using var session = opened.Value!;
        var result = await session.RunAsync(new RunRequest { All = true }, new RunObserver(() => new JsonRenderer(events)),
            CancellationToken.None);
        var runResults = result.Value?.RunId is { } id
            ? File.ReadAllText(Path.Combine(dir, ".pz", "runs", id, "run_results.json"))
            : "";
        return (result, events.ToString(), runResults);
    }

    private const string FailingCheck = "accepted_values: { column: status, values: [nope]";

    [Fact]
    public async Task A_failing_blocking_check_skips_every_sink_downstream_and_names_itself()
    {
        var dir = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, blocks: sink }}\n");

        var (result, events, runResults) = await RunAsync(dir);

        // order_totals reads stg_orders through ref(): its sink is held back; product_catalog does not read it.
        Assert.Contains("\"blockedBy\":\"stg_orders:accepted_values(status)\"", runResults, StringComparison.Ordinal);
        Assert.Contains("\"blockedBy\":\"stg_orders:accepted_values(status)\"", events, StringComparison.Ordinal);
        Assert.False(Directory.Exists(Path.Combine(dir, "out", "order_totals")));
        Assert.True(Directory.Exists(Path.Combine(dir, "out", "product_catalog")));
        Assert.Equal(RunExit.NodeFailures, result.Value!.Exit);
    }

    [Fact]
    public async Task Without_blocks_a_failing_check_leaves_the_sinks_alone()
    {
        var dir = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck} }}\n");

        var (_, _, runResults) = await RunAsync(dir);

        Assert.DoesNotContain("blockedBy", runResults, StringComparison.Ordinal);
        Assert.True(Directory.Exists(Path.Combine(dir, "out", "order_totals")));
    }

    [Fact]
    public async Task The_project_default_blocks_error_checks_but_never_a_warn_check()
    {
        var blocked = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck} }}\n", "\nengine:\n  check_blocks: sink\n");
        Assert.Contains("blockedBy", (await RunAsync(blocked)).RunResults, StringComparison.Ordinal);

        var warned = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, severity: warn }}\n",
            "\nengine:\n  check_blocks: sink\n");
        var (result, _, runResults) = await RunAsync(warned);
        Assert.DoesNotContain("blockedBy", runResults, StringComparison.Ordinal);
        Assert.Contains("\"warning\":", runResults, StringComparison.Ordinal);
        Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
    }

    [Fact]
    public void A_warn_check_cannot_block()
    {
        var dir = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, severity: warn, blocks: sink }}\n");

        var opened = new PzHost().Open(dir);

        Assert.Equal(PzErrorCode.InvalidCheck, Assert.Single(opened.Errors).Code);
    }

    [Fact]
    public async Task A_warn_checks_findings_are_masked_like_a_failing_checks()
    {
        const string Secret = "tok-secret-9f3a";
        var dir = Sample($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, severity: warn }}\n");
        var project = Path.Combine(dir, "project.yml");
        File.WriteAllText(project, File.ReadAllText(project)
            .Replace("vars:\n", "vars:\n  token: ${PZ_BLOCKING_TEST_SECRET}\n", StringComparison.Ordinal));
        File.AppendAllText(Path.Combine(dir, "data", "orders.csv"), $"99,1,50.00,{Secret}\n");
        Environment.SetEnvironmentVariable("PZ_BLOCKING_TEST_SECRET", Secret);
        try
        {
            var (result, events, runResults) = await RunAsync(dir);

            Assert.True(result.Ok, string.Join("; ", result.Errors));
            Assert.Contains("\"warning\":", runResults, StringComparison.Ordinal);
            Assert.Contains("\"warning\":", events, StringComparison.Ordinal);
            Assert.DoesNotContain(Secret, runResults, StringComparison.Ordinal);
            Assert.DoesNotContain(Secret, events, StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable("PZ_BLOCKING_TEST_SECRET", null);
        }
    }

    [Fact]
    public void Severity_and_blocks_never_change_a_checks_id()
    {
        string IdOf(string config)
        {
            var manifest = new PzHost().Analyze(Sample(config), new AnalyzeOptions(Env: EnvPolicy.Permissive));
            Assert.True(manifest.Ok, string.Join("; ", manifest.Errors.Select(e => e.Message)));
            return manifest.Value!.Nodes.Single(n => n.Kind == "check"
                && (n.Label ?? n.Name).StartsWith("stg_orders:", StringComparison.Ordinal)).Id;
        }

        var plain = IdOf($"pipeline: stg_orders\nchecks:\n  - {FailingCheck} }}\n");
        Assert.Equal(plain, IdOf($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, severity: warn }}\n"));
        Assert.Equal(plain, IdOf($"pipeline: stg_orders\nchecks:\n  - {FailingCheck}, blocks: sink }}\n"));
    }
}
