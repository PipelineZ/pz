using Pz.DuckDb;

namespace Pz.Engine.Execution;

/// <summary>The raw watermark candidate of a SourceLoad whose cursor column is marked, inside the run's own
/// staging.duckdb (<c>pz_meta.watermark_candidates</c>). Every record of the run (run_results.json, the SQL Server run
/// store, the change report) writes the cursor and type without the value, so the value a later <c>pz retry</c> needs
/// to advance the store lives only here, next to the staged rows it was computed from: it never leaves the run
/// directory and is deleted with it. Engine-internal, never surfaced to connectors or readers.</summary>
internal static class WatermarkCandidateLedger
{
    public const string Table = "pz_meta.watermark_candidates";

    public static async Task WriteAsync(IDuckSession duck, string nodeId, Pz.Engine.State.Watermark candidate,
        CancellationToken ct)
    {
        await PzMeta.EnsureSchemaAsync(duck, ct).ConfigureAwait(false);
        await duck.ExecuteAsync(
            $"create table if not exists {Table} (node_id varchar not null, cursor varchar not null, " +
            "type varchar not null, value varchar not null, primary key (node_id))", ct).ConfigureAwait(false);
        await duck.ExecuteAsync(
            $"insert or replace into {Table} values ('{PzMeta.Escape(nodeId)}', '{PzMeta.Escape(candidate.Cursor)}', " +
            $"'{PzMeta.Escape(candidate.TypeName)}', '{PzMeta.Escape(candidate.Value)}')", ct).ConfigureAwait(false);
    }

    /// <summary>The value recorded for <paramref name="nodeId"/> in the prior run's staging ATTACHed as
    /// <paramref name="alias"/> (<paramref name="catalog"/> quoted), or null when that run recorded none.</summary>
    public static async Task<string?> ReadValueAsync(IDuckSession duck, string nodeId, string cursor, string type,
        string alias, string catalog, CancellationToken ct)
    {
        var exists = await duck.ScalarAsync<long>(
            $"select count(*) from information_schema.tables where table_catalog = '{PzMeta.Escape(alias)}' " +
            "and table_schema = 'pz_meta' and table_name = 'watermark_candidates'", ct).ConfigureAwait(false);
        if (exists == 0)
        {
            return null;
        }

        var rows = await Pz.Engine.Preview.PreviewSampler.QueryStringsAsync(duck,
            $"select value from {PzMeta.Qualify(Table, catalog)} where node_id = '{PzMeta.Escape(nodeId)}' " +
            $"and cursor = '{PzMeta.Escape(cursor)}' and type = '{PzMeta.Escape(type)}'", ct).ConfigureAwait(false);
        return rows.Count == 1 ? rows[0][0] : null;
    }
}
