namespace Pz.Contracts;

/// <summary>One run's headline facts, as <c>pz runs</c> and the MCP <c>pz_runs</c> tool report them.
/// <see cref="Command"/> is "run" when the results carry no command (every run, and every file older pz wrote),
/// else the recorded verb ("test"); null when the store cannot tell. The times are the UTC ISO-8601 strings the
/// store persisted.</summary>
public sealed record RunSummary(string RunId, string? Command, string Status, string? StartedAtIso,
    string? FinishedAtIso, long? DurationMs, int Succeeded, int Failed, int Skipped, int Reused, int CarriedForward);
