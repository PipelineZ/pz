namespace Pz.Host;

/// <summary>What a run is allowed to change, computed once from its <see cref="RunMode"/>. Every decision the
/// executor used to take from a "read-only" flag reads a field here instead, so a new mode is a new row, not a new
/// condition in a very long method. <see cref="ReadOnlyState"/>: state schema required not migrated, schema
/// baselines compared never written, no watermark or sync advancement. <see cref="SnapshotCdc"/>: cdc datasets
/// read as plain snapshots, so no replication slot is touched. <see cref="WritePlanJson"/>, <see cref="Retention"/>:
/// the project-wide artifacts `pz run` maintains. <see cref="SliceRows"/>: the most rows any source read lands.
/// <see cref="RedirectSinks"/>: every sink output is written to a sandbox database instead of its real target.
/// <see cref="ChecksOnly"/>: only the project's checks (and the nodes they need) execute. <see cref="RunKind"/>:
/// the <c>command</c> a run's results are stamped with (null for a real run).</summary>
internal sealed record RunPolicy(
    bool ReadOnlyState, bool SnapshotCdc, bool WritePlanJson, bool Retention, long? SliceRows, bool RedirectSinks,
    bool ChecksOnly, string? RunKind)
{
    /// <summary>The slice a sandbox run reads when the request names none.</summary>
    internal const int DefaultSandboxSlice = 100;

    /// <summary>The largest slice a sandbox run accepts.</summary>
    internal const int MaxSandboxSlice = 100_000;

    internal static RunPolicy For(RunMode mode, long? slice = null) => mode switch
    {
        RunMode.Test => new RunPolicy(true, true, false, false, null, false, true, "test"),
        RunMode.Sandbox => new RunPolicy(true, true, false, false, slice ?? DefaultSandboxSlice, true, false, "sandbox"),
        _ => new RunPolicy(false, false, true, true, null, false, false, null),
    };
}
