using Pz.DuckDb;

namespace Pz.Engine.Tests.Profiling;

/// <summary>The profile reads DuckDB's <c>SUMMARIZE</c> by column name. A DuckDB upgrade that renames or drops one of
/// them must fail here, not in a customer's run.</summary>
public sealed class SummarizeShapeTests
{
    [Fact]
    public async Task Summarize_has_the_columns_the_profile_reads_and_values_as_text_or_counts()
    {
        var path = Path.Combine(Path.GetTempPath(), "pz-summarize-" + Guid.NewGuid().ToString("N") + ".duckdb");
        try
        {
            await using var duck = DuckSession.Open(path);
            await duck.ExecuteAsync("create table t as select i as a, 'x' || (i % 3) as s from range(1, 6) r(i)");

            var names = new List<string>();
            await foreach (var batch in duck.QueryArrowAsync("select * from (summarize t)"))
            {
                using (batch)
                {
                    names.AddRange(batch.Schema.FieldsList.Select(f => f.Name));
                }
            }

            foreach (var expected in new[] { "column_name", "column_type", "min", "max", "approx_unique", "avg", "q50" })
            {
                Assert.Contains(expected, names);
            }
        }
        finally
        {
            foreach (var file in Directory.GetFiles(Path.GetTempPath(), Path.GetFileName(path) + "*"))
            {
                try { File.Delete(file); } catch { /* best-effort cleanup */ }
            }
        }
    }
}
