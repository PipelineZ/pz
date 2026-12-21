using Pz.Core.Policy;
using Pz.Host.Policy;

namespace Pz.Host.Tests;

public sealed class PolicyDataTests
{
    private static PolicyRules Hides(params string[] globs) =>
        new(null, null, null, [], globs, PolicyBudgets.None);

    [Fact]
    public void What_a_run_records_for_anyone_hides_every_environments_rules_for_both_actors()
    {
        var file = new PolicyFile(false, new Dictionary<string, PolicyEnvironment>
        {
            ["default"] = new(Hides("orders.email"), Hides("orders.phone")),
            ["prod"] = new(null, Hides("customers.*")),
        });
        // An unlisted environment fell back to `default`, but the scope keeps the name it was asked for.
        var scope = new PolicyScope(file, "staging", PolicyActor.Human, file.Environments["default"].Human);

        var globs = PolicyData.HiddenForAnyActor(scope);

        Assert.Equal(["customers.*", "orders.email", "orders.phone"], globs.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void No_policy_hides_nothing()
    {
        Assert.Empty(PolicyData.HiddenForAnyActor(null));
        Assert.Empty(PolicyData.HiddenForAnyActor(PolicyScope.None));
    }
}
