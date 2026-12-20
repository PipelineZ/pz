using System.CommandLine;
using Pz.Cli.Commands;

namespace Pz.Cli.Tests;

/// <summary>The command line's own surface: one usage-error code and format for every verb, the grouped root help,
/// and the policy flags only on the verbs that evaluate policy.</summary>
[Collection("console-and-env-serialized")]
public sealed class CliSurfaceTests
{
    private static (int Exit, string Stdout, string Stderr) Run(params string[] args)
    {
        var stdout = new StringWriter();
        var stderr = new StringWriter();
        var (oldOut, oldErr) = (Console.Out, Console.Error);
        Console.SetOut(stdout);
        Console.SetError(stderr);
        try
        {
            var exit = CliApp.Run(CliApp.Build(), args, stderr, _ => null);
            return (exit, stdout.ToString(), stderr.ToString());
        }
        finally
        {
            Console.SetOut(oldOut);
            Console.SetError(oldErr);
        }
    }

    [Theory]
    [InlineData("unrecognized option '--bogus' for pz run.", "run", "--bogus")]
    [InlineData("unrecognized option '--no-color' for pz run.", "run", "--all", "--no-color")]
    [InlineData("unrecognized option '--bogus' for pz plan.", "plan", "--bogus")]
    [InlineData("unrecognized option '--check' for pz docs.", "docs", "--check")]
    [InlineData("unexpected argument 'extra' for pz validate.", "validate", "extra")]
    [InlineData("'bogus' is not a pz command.", "bogus")]
    [InlineData("pz preview needs <node>.", "preview")]
    [InlineData("pz state needs a command: show, rollback, set, clear.", "state")]
    [InlineData("--vars needs a value.", "run", "--vars")]
    [InlineData("--project needs a value.", "validate", "--project")]
    [InlineData("--project needs a value.", "validate", "--project", "--json")]
    [InlineData("unrecognized option '--bogus' for pz run.", "run", "--bogus", "--", "x")]
    public void Every_usage_error_has_one_code_and_one_format(string message, params string[] args)
    {
        var (exit, stdout, stderr) = Run(args);

        Assert.Equal(ExitCodes.ConfigError, exit);
        Assert.Equal("", stdout);
        var first = stderr.Split('\n')[0];
        Assert.Equal($"error PZ0618: {message}", first);
        Assert.Contains("= hint: run `pz", stderr);
        Assert.DoesNotContain("Description:", stderr);
    }

    [Fact]
    public void A_mistyped_subcommand_is_one_error_with_a_suggestion()
    {
        var (_, _, stderr) = Run("state", "shw");

        Assert.Single(stderr.Split('\n'), l => l.StartsWith("error ", StringComparison.Ordinal));
        Assert.Contains("did you mean `pz state show`?", stderr);
    }

    [Fact]
    public void A_negative_number_is_a_value_not_an_option() =>
        Assert.False(UsageErrors.IsFlagShaped("-1"));

    [Fact]
    public void Root_help_groups_every_verb_exactly_once_with_a_one_line_summary()
    {
        var root = CliApp.Build();
        var grouped = CliHelp.Groups.SelectMany(g => g.Verbs).Select(v => v.Verb).ToList();

        Assert.Equal(grouped.Count, grouped.Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(
            root.Subcommands.Select(c => c.Name).Order(StringComparer.Ordinal),
            grouped.Order(StringComparer.Ordinal));
        foreach (var (_, verbs) in CliHelp.Groups)
        {
            foreach (var (verb, summary) in verbs)
            {
                Assert.True(summary.Length <= 80, $"{verb}: the summary is one short line");
                Assert.DoesNotContain("\u2014", summary);
            }
        }
    }

    [Fact]
    public void Root_help_and_bare_pz_print_the_grouped_page()
    {
        var (helpExit, help, _) = Run("--help");
        var (bareExit, bare, _) = Run();

        Assert.Equal(ExitCodes.Ok, helpExit);
        Assert.Equal(ExitCodes.ConfigError, bareExit);
        Assert.Equal(help, bare);
        foreach (var heading in new[] { "Start:", "Author:", "Run:", "Inspect:", "State and CDC:", "Connectors:", "Agents and editors:" })
        {
            Assert.Contains("\n" + heading + "\n", help);
        }

        Assert.Contains("  run [names]", help);
        Assert.DoesNotContain("--env", help);
    }

    [Fact]
    public void A_verb_help_is_still_the_full_page()
    {
        var (exit, help, _) = Run("validate", "--help");

        Assert.Equal(ExitCodes.Ok, exit);
        Assert.Contains("--fix", help);
        Assert.Contains("--show-fixes", help);
    }

    [Theory]
    [InlineData(true, "run"), InlineData(true, "plan"), InlineData(true, "test"), InlineData(true, "retry")]
    [InlineData(true, "preview"), InlineData(true, "approve"), InlineData(true, "mcp"), InlineData(true, "serve")]
    [InlineData(false, "docs"), InlineData(false, "validate"), InlineData(false, "ls"), InlineData(false, "init")]
    [InlineData(false, "compile"), InlineData(false, "explain")]
    public void Policy_flags_appear_only_on_verbs_that_evaluate_policy(bool expected, string verb)
    {
        var command = CliApp.Build().Subcommands.Single(c => c.Name == verb);
        var names = command.Options.Select(o => o.Name).ToList();

        Assert.Equal(expected, names.Contains("--env"));
        Assert.Equal(expected, names.Contains("--actor"));
    }

    [Fact]
    public void Policy_flags_are_on_the_state_writes_and_cdc_drop()
    {
        var root = CliApp.Build();
        Command Sub(string parent, string child) =>
            root.Subcommands.Single(c => c.Name == parent).Subcommands.Single(c => c.Name == child);

        Assert.Contains(Sub("state", "set").Options, o => o.Name == "--env");
        Assert.Contains(Sub("cdc", "drop").Options, o => o.Name == "--env");
        Assert.DoesNotContain(Sub("state", "show").Options, o => o.Name == "--env");
    }
}
