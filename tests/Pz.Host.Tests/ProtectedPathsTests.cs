using Pz.Core.Validation;

namespace Pz.Host.Tests;

/// <summary>No authored source or sink location may resolve inside the project's .pz directory (PZ0629), for any
/// actor and however it is spelled; a .pzdata sibling is fine and a sandbox run still redirects its sinks there.</summary>
public sealed class ProtectedPathsTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-protected-paths", Guid.NewGuid().ToString("N"));

    public ProtectedPathsTests() => Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private HostResult<CompiledProject> Compile(string outConnection, string entity = "mart", string extraSinkKwargs = "")
    {
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: pp\nversion: \"0.1.0\"\n");
        File.WriteAllText(Path.Combine(_dir, "o.csv"), "id\n1\n");
        File.WriteAllText(Path.Combine(_dir, "connections.yml"),
            "raw:\n  connector: localfiles\n  entities:\n    orders:\n      read:\n        path: o.csv\n        format: csv\n" +
            "out:\n  connector: localfiles\n" + outConnection);
        File.WriteAllText(Path.Combine(_dir, "pipelines", "mart.sql"),
            $"INSERT INTO {{{{ sink('out', '{entity}', format: 'csv'{extraSinkKwargs}) }}}}\nselect * from {{{{ source('raw', 'orders') }}}}\n");
        var opened = new PzHost().Open(_dir);
        Assert.True(opened.Ok, string.Join("; ", opened.Errors.Select(e => e.Message)));
        return opened.Value!.Compile();
    }

    private static void AssertRefused(HostResult<CompiledProject> result)
    {
        Assert.False(result.Ok);
        Assert.Contains(result.Errors, e => e.Code == PzErrorCode.LocationInsideProjectState);
    }

    [Theory]
    [InlineData("  root: .pz/approvals\n")]
    [InlineData("  root: .pz\n")]
    [InlineData("  root: data/../.pz/approvals\n")]
    [InlineData("  root: ./.pz/\n")]
    public void A_root_inside_dot_pz_is_refused(string connection) => AssertRefused(Compile(connection));

    [Fact]
    public void An_entity_name_that_climbs_into_dot_pz_is_refused()
    {
        // The entity-name grammar already refuses an empty dotted segment (PZ0344) before the location is resolved.
        var result = Compile("  root: out\n", entity: "../.pz/approvals/x");
        Assert.False(result.Ok);
        Assert.Contains(result.Errors, e => e.Code is PzErrorCode.LocationInsideProjectState or "PZ0344");
        Assert.True(Pz.Core.Validation.ProtectedPaths.Inside(_dir, Path.Combine("out", "..", ".pz", "approvals", "x")));
    }

    [Fact]
    public void A_path_kwarg_inside_dot_pz_is_refused() =>
        AssertRefused(Compile("  root: out\n", extraSinkKwargs: ", path: '../.pz/approvals'"));

    [Fact]
    public void An_absolute_location_inside_dot_pz_is_refused() =>
        AssertRefused(Compile("  root: " + Path.Combine(_dir, ".pz", "approvals") + "\n"));

    [Fact]
    public void A_dot_pzdata_sibling_and_an_ordinary_root_stay_allowed()
    {
        Assert.True(Compile("  root: .pzdata\n").Ok);
        Assert.True(Compile("  root: out\n", entity: "pz/mart").Ok);
    }

    [Fact]
    public async Task A_sandbox_run_still_redirects_its_sinks_under_dot_pz_sandbox()
    {
        var compiled = Compile("  root: out\n");
        Assert.True(compiled.Ok);
        var session = new PzHost().Open(_dir).Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        var outcome = await session.RunAsync(
            new RunRequest { Mode = RunMode.Sandbox, All = true, Slice = 5 }, null, CancellationToken.None);
        Assert.Equal(RunExit.Succeeded, outcome.Value!.Exit);
        Assert.True(Directory.Exists(Path.Combine(_dir, ".pz", "sandbox")));
        Assert.False(Directory.Exists(Path.Combine(_dir, "out")));
    }
}
