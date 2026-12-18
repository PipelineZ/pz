using Pz.Core.Policy;
using Pz.Core.Validation;

namespace Pz.Core.Tests.Loading;

public sealed class PolicyLoaderTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("pz-policy-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private (PolicyFile? File, List<PzError> Errors) Load(string? yaml)
    {
        if (yaml is not null)
        {
            File.WriteAllText(Path.Combine(_dir, "policy.yml"), yaml);
        }

        var errors = new List<PzError>();
        return (PolicyLoader.Load(_dir, errors), errors);
    }

    [Fact]
    public void Absent_file_is_no_policy_and_no_error()
    {
        var (file, errors) = Load(null);
        Assert.Null(file);
        Assert.Empty(errors);
    }

    [Fact]
    public void Full_example_parses()
    {
        var (file, errors) = Load("""
            version: 1
            strict_env: true
            environments:
              prod:
                human:
                  run: real
                  connections: { read: ["*"], write: ["warehouse", "s3_*"] }
                  approval: [replace, full_refresh]
                  budgets: { max_rows_written: 5000000, max_bytes_written: 2GiB }
                agent:
                  run: sandbox
                  connections: { read: ["*"], write: [] }
                  hide_columns: ["customers.email", "*.ssn"]
                  budgets: { preview_rows: 20 }
            """);
        Assert.Empty(errors);
        Assert.True(file!.StrictEnv);
        var human = file.Environments["prod"].Human!;
        Assert.Equal(PolicyRunScope.Real, human.Run);
        Assert.Equal(["warehouse", "s3_*"], human.WriteConnections);
        Assert.Equal(2L << 30, human.Budgets.MaxBytesWritten);
        var agent = file.Environments["prod"].Agent!;
        Assert.Equal(PolicyRunScope.Sandbox, agent.Run);
        Assert.Empty(agent.WriteConnections!);
        Assert.Equal(20, agent.Budgets.PreviewRows);
        Assert.Equal(["customers.email", "*.ssn"], agent.HideColumns);
    }

    [Fact]
    public void A_file_with_only_one_rule_is_valid()
    {
        var (file, errors) = Load("version: 1\nenvironments:\n  default:\n    agent:\n      run: sandbox\n");
        Assert.Empty(errors);
        Assert.Null(file!.Environments["default"].Human);
        Assert.Null(file.Environments["default"].Agent!.ReadConnections);
    }

    [Fact]
    public void Every_problem_is_reported_at_once_as_PZ0620()
    {
        var (file, errors) = Load("""
            version: 2
            strict_env: maybe
            surprise: 1
            environments:
              prod:
                agent:
                  run: sometimes
                  approval: [replace, explode]
                  connections: { read: "*", extra: [] }
                  budgets: { max_rows_written: -1, preview_rows: lots }
                  hide: [x]
            """);
        Assert.Null(file);
        Assert.All(errors, e => Assert.Equal(PzErrorCode.PolicyInvalid, e.Code));
        var text = string.Join('\n', errors.Select(e => e.Message));
        foreach (var expected in new[]
        {
            "'version' is required", "strict_env", "unknown key 'surprise'", "run must be one of", "'explode'",
            "connections.read must be a list", "unknown key 'extra'", "max_rows_written", "preview_rows", "unknown key 'hide'",
        })
        {
            Assert.Contains(expected, text, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Missing_version_and_malformed_yaml_are_PZ0620()
    {
        var (_, missing) = Load("environments: {}\n");
        Assert.Contains(missing, e => e.Code == PzErrorCode.PolicyInvalid && e.Message.Contains("'version'", StringComparison.Ordinal));
        var (_, broken) = Load("version: [1\n");
        Assert.Single(broken);
        Assert.Equal(PzErrorCode.PolicyInvalid, broken[0].Code);
    }

    [Theory]
    [InlineData("a*", "abc", true)]
    [InlineData("*", "", true)]
    [InlineData("s3_*", "s3_prod", true)]
    [InlineData("s3_*", "S3_prod", false)]
    [InlineData("*.ssn", "users.ssn", true)]
    [InlineData("w*e*e", "warehouse", true)]
    [InlineData("wh", "warehouse", false)]
    [InlineData("a?c", "abc", false)]
    public void Glob_is_star_only_and_case_sensitive(string pattern, string text, bool expected) =>
        Assert.Equal(expected, PolicyGlob.IsMatch(pattern, text));

    [Theory]
    [InlineData("100", 100L)]
    [InlineData("2GiB", 2L << 30)]
    [InlineData("5 MiB", 5L << 20)]
    [InlineData("1KiB", 1024L)]
    public void Sizes_parse(string text, long expected)
    {
        Assert.True(PolicyLoader.TryParseSize(text, out var bytes));
        Assert.Equal(expected, bytes);
    }

    [Fact]
    public void Bad_sizes_do_not_parse()
    {
        Assert.False(PolicyLoader.TryParseSize("-1", out _));
        Assert.False(PolicyLoader.TryParseSize("2GB", out _));
        Assert.False(PolicyLoader.TryParseSize("9999999999999999GiB", out _));
    }
}
