using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host.Tests;

public sealed class RunMetadataTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public RunMetadataTests() => Directory.CreateDirectory(_work);

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Sample()
    {
        var dir = Path.Combine(_work, "sample");
        Copy(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), dir);
        return dir;
    }

    private static void Copy(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.GetFiles(from)) { File.Copy(file, Path.Combine(to, Path.GetFileName(file)), true); }
        foreach (var sub in Directory.GetDirectories(from)) { Copy(sub, Path.Combine(to, Path.GetFileName(sub))); }
    }

    [Fact]
    public async Task A_finished_runs_metadata_joins_its_profile_to_the_bound_schema_and_lineage()
    {
        var dir = Sample();
        var host = new PzHost();
        var manifest = (await host.AnalyzeAsync(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive, BindSchemas: true))).Value!;
        var node = manifest.Nodes.First(n => n.Name == "stg_orders");
        var runDir = Path.Combine(dir, ".pz", "runs", "r1");
        Directory.CreateDirectory(runDir);
        File.WriteAllBytes(Path.Combine(runDir, "run_results.json"), RunResultsJson.Write(new RunResults
        {
            RunId = "r1", Status = "success", StartedAt = "2026-01-01T00:00:00.000Z",
            Nodes =
            [
                new RunNodeResult
                {
                    Id = node.Id, Kind = "Pipeline", Name = "stg_orders", Status = "success", Rows = 3,
                    Profile = new NodeProfile { RowCount = 3, Columns = [new NodeProfileColumn { Name = "id", Type = "BIGINT", NullCount = 0 }] },
                },
            ],
        }));

        var result = await host.RunMetadataAsync(dir);

        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        using var document = JsonDocument.Parse(result.Value!);
        Assert.Equal("r1", document.RootElement.GetProperty("runId").GetString());
        var stg = document.RootElement.GetProperty("nodes").EnumerateArray().Single(n => n.GetProperty("name").GetString() == "stg_orders");
        Assert.Equal(3, stg.GetProperty("profile").GetProperty("rowCount").GetInt64());
        Assert.True(stg.GetProperty("outputSchema").GetArrayLength() > 0);
        Assert.True(stg.TryGetProperty("lineage", out _));
        Assert.Equal(result.Value, (await host.RunMetadataAsync(dir, "r1")).Value);
    }

    [Fact]
    public async Task A_missing_run_is_a_coded_error_with_a_next_step()
    {
        var result = await new PzHost().RunMetadataAsync(Sample(), "nope");

        var error = Assert.Single(result.Errors);
        Assert.Equal(PzErrorCode.NoPriorRun, error.Code);
        Assert.NotNull(error.Hint);
    }
}
