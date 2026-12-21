using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Core.Tests.Loading;

/// <summary>The long form of a var declares a type; its default and every <c>--vars</c> override are coerced to it,
/// and what does not fit is PZ0138. Any other value, a mapping included, is a plain var as before.</summary>
public class TypedVarsTests
{
    private static PzProject Load(string vars, IReadOnlyDictionary<string, object?>? overrides = null,
        IReadOnlyDictionary<string, string>? env = null)
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-typed-vars-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        File.WriteAllText(Path.Combine(dir, "project.yml"), $"name: t\nversion: \"1\"\nvars:\n{vars}");
        File.WriteAllText(Path.Combine(dir, "connections.yml"), "crm:\n  connector: localfiles\n");
        try
        {
            return ProjectLoader.Load(dir, env ?? new Dictionary<string, string>(), overrides);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    private static PzError Error(string vars, IReadOnlyDictionary<string, object?>? overrides = null) =>
        Assert.Single(Assert.Throws<PzValidationException>(() => Load(vars, overrides)).Errors,
            e => e.Code == PzErrorCode.VarTypeInvalid);

    [Fact]
    public void A_typed_var_renders_its_default_and_describes_itself()
    {
        var project = Load("  min_amount:\n    type: integer\n    default: \"10\"\n    description: Smallest order\n  plain: 5\n");

        Assert.Equal(10L, project.Vars["min_amount"]);
        Assert.Equal(5L, project.Vars["plain"]);
        var typed = project.VarDecls[0];
        Assert.Equal(("min_amount", "integer", (object?)10L, "Smallest order"), (typed.Name, typed.Type, typed.Default, typed.Description));
        Assert.Null(project.VarDecls[1].Type);
    }

    [Fact]
    public void An_override_is_coerced_to_the_type()
    {
        var project = Load("  since:\n    type: date\n    default: 2026-01-01\n  rate:\n    type: number\n    default: 0.5\n",
            new Dictionary<string, object?> { ["since"] = "2026-02-03", ["rate"] = "2" });

        Assert.Equal("2026-02-03", project.Vars["since"]);
        Assert.Equal(2L, project.Vars["rate"]);
        Assert.Equal("2026-02-03", project.VarDecls[0].Value);
    }

    [Theory]
    [InlineData("  n:\n    type: integer\n    default: ten\n")]
    [InlineData("  n:\n    type: integer\n")]
    [InlineData("  n:\n    type: boolean\n    default: maybe\n")]
    [InlineData("  n:\n    type: date\n    default: 31/01/2026\n")]
    [InlineData("  n:\n    type: string\n    default: a\n    options: [b, c]\n")]
    [InlineData("  n:\n    type: string\n    default: a\n    options: a\n")]
    public void A_bad_declaration_is_PZ0138(string vars) => Assert.Contains("'n'", Error(vars).Message, StringComparison.Ordinal);

    [Fact]
    public void An_override_of_the_wrong_type_or_outside_the_options_is_PZ0138()
    {
        const string Vars = "  region:\n    type: string\n    default: eu\n    options: [eu, us]\n  n:\n    type: integer\n    default: 1\n";

        Assert.Contains("one of", Error(Vars, new Dictionary<string, object?> { ["region"] = "apac" }).Message, StringComparison.Ordinal);
        Assert.Contains("integer", Error(Vars, new Dictionary<string, object?> { ["n"] = "1.5" }).Message, StringComparison.Ordinal);
    }

    [Fact]
    public void A_mapping_that_is_not_a_declaration_stays_a_plain_var()
    {
        var project = Load("  thresholds:\n    type: high\n    default: 3\n  other:\n    type: integer\n    default: 1\n    unit: rows\n");

        Assert.All(project.VarDecls, v => Assert.Null(v.Type));
        Assert.IsType<Dictionary<string, object?>>(project.Vars["thresholds"]);
    }

    [Fact]
    public void A_default_read_from_the_environment_is_marked_and_checked_against_its_value()
    {
        var project = Load("  batch:\n    type: integer\n    default: ${BATCH}\n", env: new Dictionary<string, string> { ["BATCH"] = "500" });
        Assert.True(project.VarDecls[0].FromEnv);
        Assert.Equal(500L, project.Vars["batch"]);

        Assert.Throws<PzValidationException>(() =>
            Load("  batch:\n    type: integer\n    default: ${BATCH}\n", env: new Dictionary<string, string> { ["BATCH"] = "lots" }));
    }

    [Theory]
    [InlineData("  n:\n    type: string\n    default: a\n    options: [a, \"${OPT}\"]\n")]
    [InlineData("  n:\n    type: string\n    default: a\n    description: \"for ${OPT}\"\n")]
    public void Options_and_description_cannot_read_the_environment(string vars)
    {
        var errors = Assert.Throws<PzValidationException>(() =>
            Load(vars, env: new Dictionary<string, string> { ["OPT"] = "opt-secret-value" })).Errors;

        var error = Assert.Single(errors, e => e.Code == PzErrorCode.VarTypeInvalid);
        Assert.Contains("cannot read the environment", error.Message, StringComparison.Ordinal);
        Assert.All(errors, e => Assert.DoesNotContain("opt-secret-value", e.Message + e.Hint, StringComparison.Ordinal));
    }

    [Fact]
    public void A_bad_value_read_from_the_environment_or_under_a_secret_name_is_never_printed()
    {
        var fromEnv = Assert.Throws<PzValidationException>(() => Load("  batch:\n    type: integer\n    default: ${BATCH}\n",
            env: new Dictionary<string, string> { ["BATCH"] = "env-secret-value" })).Errors;
        Assert.All(fromEnv, e => Assert.DoesNotContain("env-secret-value", e.Message + e.Hint, StringComparison.Ordinal));

        var secretNamed = Error("  api_token:\n    type: integer\n    default: tok-literal-value\n");
        Assert.DoesNotContain("tok-literal-value", secretNamed.Message, StringComparison.Ordinal);

        var overridden = Error("  api_token:\n    type: integer\n    default: 1\n",
            new Dictionary<string, object?> { ["api_token"] = "tok-override-value" });
        Assert.DoesNotContain("tok-override-value", overridden.Message, StringComparison.Ordinal);
    }
}
