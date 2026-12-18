using Pz.Contracts;

namespace Pz.Host.Tests;

public sealed class ManifestMaterializationTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task A_pipeline_node_carries_its_materialization()
    {
        Directory.CreateDirectory(Path.Combine(_work, "pipelines", "configs"));
        File.WriteAllText(Path.Combine(_work, "project.yml"), "name: mat\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(_work, "connections.yml"),
            "raw:\n  connector: localfiles\n  root: in\n  entities:\n    o:\n      read:\n        path: o.csv\n" +
            "        format: csv\n        columns:\n          id: bigint\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "t.sql"), "select id from {{ source('raw', 'o') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "v.sql"), "select id from {{ ref('t') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "e.sql"), "select id from {{ ref('v') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "z.sql"), "select id from {{ ref('e') }}\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "v.yml"), "pipeline: v\nmaterialization: view\n");
        File.WriteAllText(Path.Combine(_work, "pipelines", "configs", "e.yml"), "pipeline: e\nmaterialization: ephemeral\n");

        var result = await new PzHost().AnalyzeAsync(_work);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        var byName = result.Value!.Nodes.Where(n => n.Kind == "pipeline").ToDictionary(n => n.Name, n => n.Materialization);
        Assert.Equal("table", byName["t"]);
        Assert.Equal("view", byName["v"]);
        Assert.Equal("table", byName["z"]);
        Assert.All(result.Value.Nodes.Where(n => n.Kind != "pipeline"), n => Assert.Null(n.Materialization));
        Assert.Equal("ephemeral", byName.GetValueOrDefault("e", "ephemeral"));
    }
}
