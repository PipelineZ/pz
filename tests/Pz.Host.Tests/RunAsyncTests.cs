using Pz.Core.Validation;
using Pz.Diagnostics.Events;
using Pz.Diagnostics.Rendering;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;

namespace Pz.Host.Tests;

// Console.Out/Error are process-global; the test that swaps them cannot overlap with anything else that writes.
[Collection("console-serialized")]
public sealed class RunAsyncTests : IDisposable
{
    private readonly string _work = Path.Combine(Path.GetTempPath(), "pz-host-run-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_work, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private string Sample(string? retentionKeepLast = null)
    {
        var dir = Path.Combine(_work, Guid.NewGuid().ToString("N"));
        CopyTree(Path.Combine(AppContext.BaseDirectory, "TemplatesSample"), dir);
        if (retentionKeepLast is not null)
        {
            var path = Path.Combine(dir, "project.yml");
            File.WriteAllText(path, File.ReadAllText(path).Replace("keep_last: 10", $"keep_last: {retentionKeepLast}"));
        }

        return dir;
    }

    private static ProjectSession Open(PzHost host, string dir, Action<HostMessage>? onMessage = null)
    {
        var opened = host.Open(dir, new OpenOptions(OnMessage: onMessage));
        Assert.True(opened.Ok, string.Join("; ", opened.Errors));
        var session = opened.Value!;
        Assert.True(session.Compile(new CompileOptions(Anchor: true)).Ok);
        return session;
    }

    private static RunRequest Request(Func<RunRequest, RunRequest>? with = null) =>
        with?.Invoke(new RunRequest { All = true }) ?? new RunRequest { All = true };

    private static string RunsDir(string dir) => Path.Combine(dir, ".pz", "runs");

    [Fact]
    public async Task A_run_of_the_sample_writes_nothing_to_the_console()
    {
        var dir = Sample();
        var originalOut = Console.Out;
        var originalErr = Console.Error;
        Console.SetOut(new ThrowingWriter());
        Console.SetError(new ThrowingWriter());
        HostResult<RunOutcome> result;
        try
        {
            await using var session = Open(new PzHost(), dir);
            result = await session.RunAsync(
                Request(), new RunObserver(() => new CollectingRenderer([])), CancellationToken.None);
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalErr);
        }

        Assert.True(result.Ok, string.Join("; ", result.Errors));
        Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
        Assert.Equal(RunStatus.Success, result.Value.Status);
        Assert.NotEmpty(result.Value.Nodes);
    }

    [Fact]
    public async Task Messages_come_in_run_order_and_reach_the_sink_in_lockstep()
    {
        var dir = Sample(retentionKeepLast: "1");
        var request = Request(r => r with
        {
            TraceParent = "not-a-traceparent",
            Telemetry = new TelemetryOptions(TelemetryProtocol.Grpc, new Uri("http://127.0.0.1:1"), null, null, null),
        });

        await using (var first = Open(new PzHost(), dir))
        {
            Assert.True((await first.RunAsync(request, null, CancellationToken.None)).Ok);
        }

        var live = new List<HostMessage>();
        var summaryRunResults = new List<string>();
        await using var session = Open(new PzHost(), dir, message =>
        {
            live.Add(message);
            if (message is { Kind: HostMessageKind.Summary, Text: var text } && text.StartsWith("run ", StringComparison.Ordinal))
            {
                // Delivered while the run is still finalizing: the terminal snapshot has not been written yet.
                var id = text["run ".Length..text.IndexOf(':', StringComparison.Ordinal)];
                summaryRunResults.Add(File.ReadAllText(Path.Combine(RunsDir(dir), id, "run_results.json")));
            }
        });
        var result = await session.RunAsync(request, null, CancellationToken.None);

        Assert.True(result.Ok);
        Assert.Equal(
            [HostMessageKind.Notice, HostMessageKind.Summary, HostMessageKind.Summary],
            result.Messages.Select(m => m.Kind));
        Assert.StartsWith("ignoring TRACEPARENT 'not-a-traceparent'", result.Messages[0].Text);
        Assert.StartsWith($"run {result.Value!.RunId}: ", result.Messages[1].Text);
        Assert.StartsWith("cleaned 1 staging database(s)", result.Messages[2].Text);
        Assert.Equal(result.Messages, live);
        Assert.Contains("\"status\":\"running\"", Assert.Single(summaryRunResults));
    }

    [Fact]
    public async Task Finalisation_writes_the_terminal_snapshot_last_after_the_renderer_is_gone_and_the_summary_said()
    {
        var dir = Sample();
        var log = new Log();
        var host = new PzHost(new HostOptions { StateDecorator = s => s with { Artifacts = new RecordingArtifacts(s.Artifacts, log) } });
        await using var session = Open(host, dir, m =>
        {
            if (m.Kind == HostMessageKind.Summary) log.Add("summary");
        });

        var result = await session.RunAsync(
            Request(), new RunObserver(() => new DisposeLoggingRenderer(log, throwOnDispose: false)), CancellationToken.None);

        Assert.True(result.Ok);
        var entries = log.Snapshot();
        Assert.Equal("write:success", entries[^1]);
        Assert.Single(entries, e => e == "write:success");
        Assert.All(entries[..^1], e => Assert.True(e is "write:running" or "renderer-disposed" or "summary", e));
        Assert.True(entries.IndexOf("renderer-disposed") < entries.IndexOf("summary"));
        Assert.True(entries.IndexOf("summary") < entries.Count - 1);
    }

    [Fact]
    public async Task A_hung_renderer_costs_an_advisory_not_the_terminal_snapshot()
    {
        var dir = Sample();
        var log = new Log();
        var host = new PzHost(new HostOptions { StateDecorator = s => s with { Artifacts = new RecordingArtifacts(s.Artifacts, log) } });
        using var release = new ManualResetEventSlim();
        await using var session = Open(host, dir);

        try
        {
            var result = await session.RunAsync(
                Request(r => r with { DrainTimeout = TimeSpan.FromMilliseconds(20) }),
                new RunObserver(() => new HungRenderer(release)), CancellationToken.None);

            Assert.True(result.Ok);
            Assert.Equal(RunExit.Succeeded, result.Value!.Exit);
            var advisory = Assert.Single(result.Messages, m => m.Kind == HostMessageKind.Advisory);
            Assert.StartsWith("renderer did not finish draining run events within", advisory.Text);
            Assert.Equal("write:success", log.Snapshot()[^1]);
        }
        finally
        {
            release.Set();
        }
    }

    [Fact]
    public async Task A_renderer_that_throws_on_dispose_leaves_the_run_marked_running()
    {
        var dir = Sample();
        var log = new Log();
        var host = new PzHost(new HostOptions { StateDecorator = s => s with { Artifacts = new RecordingArtifacts(s.Artifacts, log) } });
        await using var session = Open(host, dir);

        var result = await session.RunAsync(
            Request(), new RunObserver(() => new DisposeLoggingRenderer(log, throwOnDispose: true)), CancellationToken.None);

        Assert.False(result.Ok);
        Assert.Equal(RunExit.Fatal, result.Value!.Exit);
        Assert.Equal(PzErrorCode.UnexpectedEngineFailure, Assert.Single(result.Errors).Code);
        Assert.DoesNotContain("write:success", log.Snapshot());
        Assert.Equal("write:running", log.Snapshot().Last(e => e.StartsWith("write:", StringComparison.Ordinal)));
    }

    [Fact]
    public async Task The_run_id_is_the_run_directory_and_the_lock_is_held_exactly_as_long_as_the_run()
    {
        var dir = Sample();
        var heldDuring = new List<bool>();
        await using var session = Open(new PzHost(), dir);

        var result = await session.RunAsync(
            Request(),
            new RunObserver(() => new CollectingRenderer([], onRender: () =>
            {
                var runDir = Assert.Single(Directory.GetDirectories(RunsDir(dir)));
                heldDuring.Add(!RunDirLock.IsFree(runDir));
            })),
            CancellationToken.None);

        Assert.True(result.Ok);
        var runDirs = Directory.GetDirectories(RunsDir(dir));
        var runDir = Assert.Single(runDirs);
        Assert.Equal(Path.GetFileName(runDir), result.Value!.RunId);
        Assert.NotEmpty(heldDuring);
        Assert.All(heldDuring, Assert.True);
        Assert.True(RunDirLock.IsFree(runDir));
    }

    [Fact]
    public void A_malformed_state_url_is_a_usage_refusal_without_an_error_code()
    {
        var opened = new PzHost().Open(Sample(), new OpenOptions(StateUrl: "not a url"));

        Assert.False(opened.Ok);
        Assert.Null(opened.Value);
        Assert.Empty(opened.Errors);
        Assert.Equal("invalid --state-url value 'not a url' (expected an absolute http(s) URL)", opened.Usage);
    }

    private sealed class Log
    {
        private readonly List<string> _entries = [];
        private readonly Lock _gate = new();

        public void Add(string entry)
        {
            lock (_gate)
            {
                _entries.Add(entry);
            }
        }

        public List<string> Snapshot()
        {
            lock (_gate)
            {
                return [.. _entries];
            }
        }
    }

    private sealed class RecordingArtifacts(IRunArtifactStore inner, Log log) : IRunArtifactStore
    {
        public void WriteSnapshot(string runId, string startedAtIso, IReadOnlyList<NodeResult> completed, string status,
            long? eventsDropped = null, RunPhasesPayload? phases = null, IReadOnlyList<LoadedExtension>? extensions = null,
            string? command = null)
        {
            log.Add($"write:{status}");
            inner.WriteSnapshot(runId, startedAtIso, completed, status, eventsDropped, phases, extensions, command);
        }

        public PriorRun? ReadLatest() => inner.ReadLatest();

        public IEnumerable<PriorRun> ReadAllNewestFirst() => inner.ReadAllNewestFirst();

        public IReadOnlyList<RunCandidate> ListCandidates() => inner.ListCandidates();

        public void Delete(string runId) => inner.Delete(runId);
    }

    private sealed class CollectingRenderer(List<RunEvent> events, Action? onRender = null) : IEventRenderer
    {
        public void Render(RunEvent evt)
        {
            lock (events)
            {
                events.Add(evt);
            }

            onRender?.Invoke();
        }
    }

    private sealed class DisposeLoggingRenderer(Log log, bool throwOnDispose) : IEventRenderer, IDisposable
    {
        public void Render(RunEvent evt)
        {
        }

        public void Dispose()
        {
            log.Add("renderer-disposed");
            if (throwOnDispose)
            {
                throw new InvalidOperationException("renderer refused to close");
            }
        }
    }

    private sealed class HungRenderer(ManualResetEventSlim release) : IEventRenderer
    {
        public void Render(RunEvent evt) => release.Wait();
    }

    private sealed class ThrowingWriter : TextWriter
    {
        public override System.Text.Encoding Encoding => System.Text.Encoding.UTF8;

        public override void Write(char value) => throw new InvalidOperationException("Pz.Host wrote to the console");
    }

    private static void CopyTree(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(to, Path.GetRelativePath(from, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target, overwrite: true);
        }
    }
}
