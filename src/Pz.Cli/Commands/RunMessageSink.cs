using Pz.Host;

namespace Pz.Cli.Commands;

/// <summary>Where a run's <see cref="HostMessage"/>s go on the console. Run-time notes and the summary lines share
/// one stream: json mode's "every stdout line parses as JSON" contract (the run_completed NDJSON event already
/// carries the summary) sends them to stderr, text mode to stdout. Compile notices, said before the run starts,
/// always go to stdout. Advisories are <c>warning:</c> lines on stderr. <paramref name="runtimeNotices"/> also
/// collects every run-time note. <paramref name="printCompileWarnings"/> is off for `pz retry` and `pz test`, which
/// have never printed a project's compile warnings. Messages arrive from executor threads, so every write is
/// serialized.</summary>
internal sealed class RunMessageSink(
    string logFormat, ICollection<string>? runtimeNotices, bool printCompileWarnings = true)
{
    private readonly TextWriter _noticeWriter = logFormat == "json" ? Console.Error : Console.Out;
    private readonly Lock _gate = new();
    private bool _compiled;

    /// <summary>The project has compiled: from here a <see cref="HostMessageKind.Notice"/> is a run-time one.</summary>
    public void CompileDone() => _compiled = true;

    public void Handle(HostMessage message)
    {
        lock (_gate)
        {
            switch (message.Kind)
            {
                case HostMessageKind.Warning:
                    if (printCompileWarnings)
                    {
                        SharedInputHelpers.WriteWarnings([message.Warning!]);
                    }

                    break;
                case HostMessageKind.Notice when !_compiled:
                    Console.WriteLine($"note: {message.Text}");
                    break;
                case HostMessageKind.Notice:
                    runtimeNotices?.Add(message.Text);
                    _noticeWriter.WriteLine($"note: {message.Text}");
                    break;
                case HostMessageKind.Advisory:
                    Console.Error.WriteLine($"warning: {message.Text}");
                    break;
                case HostMessageKind.Summary:
                    _noticeWriter.WriteLine(message.Text);
                    break;
            }
        }
    }

    /// <summary>A run-time note raised by the caller's own telemetry exporter rather than by the host.</summary>
    public void RuntimeNote(string text) => Handle(new HostMessage(HostMessageKind.Notice, text));
}
