using ModelContextProtocol;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Rendering;

namespace Pz.Mcp.Handlers;

/// <summary>Turns a run's event stream into MCP <c>notifications/progress</c>: one notification when the run starts
/// (progress 0 of the node count) and one per finished node, so a client that sent a progress token can show how far a
/// long run is. Rendering is presentation-only and best-effort, like every renderer: a failing report never
/// affects the run.</summary>
internal sealed class RunProgressRenderer(IProgress<ProgressNotificationValue> progress) : IEventRenderer
{
    private int _total;
    private int _done;

    public void Render(RunEvent evt)
    {
        switch (evt)
        {
            case RunStartedEvent started:
                _total = started.NodeCount;
                Report(0, $"run {started.RunId} started: {started.NodeCount} nodes");
                break;
            case NodeCompletedEvent completed:
                Report(++_done, $"{completed.Kind} {completed.Name}: {completed.Status}");
                break;
        }
    }

    private void Report(int done, string message)
    {
        try
        {
            progress.Report(new ProgressNotificationValue { Progress = done, Total = _total, Message = message });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // best-effort: the client may have gone away mid-run
        }
    }
}
