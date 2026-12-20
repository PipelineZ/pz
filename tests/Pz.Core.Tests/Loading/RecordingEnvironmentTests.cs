using Pz.Core.Loading;

namespace Pz.Core.Tests.Loading;

public sealed class RecordingEnvironmentTests
{
    private static RecordingEnvironment Env() => new(new Dictionary<string, string>
    {
        ["DB_PASSWORD"] = "hunter22",
        ["HOME"] = "/home/x",
        ["PATH"] = "/usr/bin",
    });

    [Fact]
    public void Only_the_variables_a_lookup_found_are_recorded()
    {
        var env = Env();
        env.TryGetValue("DB_PASSWORD", out _);
        _ = env["HOME"];
        env.TryGetValue("MISSING", out _);

        Assert.Equal(["/home/x", "hunter22"], env.ValuesRead.Order(StringComparer.Ordinal));
    }

    [Fact]
    public void Enumerating_records_nothing()
    {
        var env = Env();
        _ = env.ToList();
        _ = env.ContainsKey("PATH");

        Assert.Empty(env.ValuesRead);
    }

    [Fact]
    public void The_unrecorded_view_records_nothing()
    {
        var env = Env();
        env.Unrecorded.TryGetValue("DB_PASSWORD", out _);

        Assert.Empty(env.ValuesRead);
    }
}
