using Pz.Contracts;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>What a <see cref="HostMessage"/> is. <see cref="Notice"/> is a compile or validation
/// <c>note:</c>; <see cref="Warning"/> a non-blocking <see cref="PzWarning"/> (carried in
/// <see cref="HostMessage.Warning"/>); <see cref="Advisory"/> a note about how the host was set up
/// (<c>--no-lock-check</c>, a connector package's own <c>warn</c>) that no result envelope carries;
/// <see cref="Summary"/> a verbatim line (the run's own result line, the retention line) a front end prints
/// as it is, without a prefix.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public enum HostMessageKind
{
    Notice,
    Warning,
    Advisory,
    Summary,
}

/// <summary>One thing the host has to say besides errors. <see cref="Text"/> is the bare message: no
/// <c>note:</c>/<c>warning:</c> prefix, which is how a front end renders it.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record HostMessage(HostMessageKind Kind, string Text, PzWarning? Warning = null);

/// <summary>The outcome of a host call. <see cref="Messages"/> is every message in the order it was
/// produced; the same messages reach <see cref="OpenOptions.OnMessage"/> as they are produced, so a front
/// end that prints as it goes and one that reads the list afterwards see the same sequence.
/// <see cref="IsFatal"/> carries <see cref="PzValidationException.IsFatal"/> of the failure that made
/// <see cref="Errors"/> non-empty. <see cref="Usage"/> is a refusal of the call itself that has no error code
/// (a malformed <see cref="OpenOptions.StateUrl"/>): the bare message, which a front end words as its own
/// usage error. <see cref="NodeFailed"/> marks a failure that is a node's own (a fresh preview whose node
/// failed), which a front end exits differently from a configuration error.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record HostResult<T>(
    T? Value, IReadOnlyList<Diagnostic> Errors, IReadOnlyList<HostMessage> Messages, bool IsFatal = false,
    string? Usage = null, bool NodeFailed = false)
{
    public bool Ok => Errors.Count == 0 && Usage is null;

    /// <summary>The <see cref="HostMessageKind.Notice"/> messages, in order.</summary>
    public IEnumerable<string> Notices =>
        Messages.Where(m => m.Kind == HostMessageKind.Notice).Select(m => m.Text);

    /// <summary>The <see cref="HostMessageKind.Warning"/> messages' warnings, in order.</summary>
    public IReadOnlyList<PzWarning> Warnings =>
        [.. Messages.Where(m => m.Kind == HostMessageKind.Warning && m.Warning is not null).Select(m => m.Warning!)];
}
