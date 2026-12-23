using System.Text.Json.Nodes;
using Pz.Contracts;
using Pz.Host;

namespace Pz.Lsp;

public sealed partial class LspServer
{
    private readonly Dictionary<string, ProjectState> _projects = new(StringComparer.Ordinal);

    /// <summary>What the server knows of one project: the latest analysis (kept when a later one fails to load, so
    /// completion still has names to offer), the diagnostics it published and the buffer versions it saw.</summary>
    private sealed class ProjectState(string root)
    {
        public string Root { get; } = root;

        public Manifest? Manifest { get; set; }

        /// <summary>Compiled SQL by pipeline name, read on the first hover after an analysis.</summary>
        public IReadOnlyDictionary<string, string>? Sql { get; set; }

        /// <summary>The open buffers the latest analysis read, so hover compiles the same text.</summary>
        public ProjectOverlay? Overlay { get; set; }

        public IReadOnlyList<Finding> Diagnostics { get; set; } = [];

        public HashSet<string> Published { get; set; } = new(StringComparer.Ordinal);

        public Dictionary<string, int> AnalyzedVersions { get; set; } = new(StringComparer.Ordinal);

        public CancellationTokenSource? Cts { get; set; }

        public Task Running { get; set; } = Task.CompletedTask;
    }

    /// <summary>A diagnostic and its LSP severity: 1 for an error, 2 for a warning.</summary>
    private sealed record Finding(Diagnostic Diagnostic, int Severity);

    private ProjectState? StateFor(string path)
    {
        if (FindProjectRoot(path) is not { } root)
        {
            return null;
        }

        if (!_projects.TryGetValue(root, out var state))
        {
            _projects[root] = state = new ProjectState(root);
        }

        return state;
    }

    /// <summary>How long typing must pause before an edit starts an analysis.</summary>
    internal static TimeSpan ChangeDebounce { get; set; } = TimeSpan.FromMilliseconds(300);

    /// <summary>Opening, editing, saving or closing a file starts an analysis of its project, with every open buffer of
    /// that project laid over the saved files: diagnostics follow what the editor shows, unsaved or not. An edit
    /// waits for <see cref="ChangeDebounce"/> of quiet first; a newer request cancels an older one.</summary>
    private Task ScheduleAnalysisAsync(string path, bool debounce = false)
    {
        if (StateFor(path) is not { } state)
        {
            return Task.CompletedTask;
        }

        state.Cts?.Cancel();
        var cts = state.Cts = new CancellationTokenSource();
        var open = _docs.Values.Where(d => IsInside(state.Root, d.Path)).ToList();
        var versions = open.ToDictionary(d => d.Uri, d => d.Version, StringComparer.Ordinal);
        var overlay = OverlayOf(state.Root, open);
        var previous = state.Running;
        state.Running = Task.Run(async () =>
        {
            await previous.ConfigureAwait(false);
            if (debounce)
            {
                try
                {
                    await Task.Delay(ChangeDebounce, cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return; // a newer edit or save took over
                }
            }

            await AnalyzeAsync(state, versions, overlay, cts.Token).ConfigureAwait(false);
        });
        return Task.CompletedTask;
    }

    private static readonly string[] OverlayExtensions = [".yml", ".yaml", ".sql", ".md"];

    /// <summary>The open buffers of a project that pz reads as project files (a project-relative <c>.yml</c>,
    /// <c>.yaml</c>, <c>.sql</c> or <c>.md</c> outside any dot directory), snapshotted now; null when there are none.</summary>
    private static ProjectOverlay? OverlayOf(string root, IEnumerable<OpenDocument> open)
    {
        var files = new List<OverlayFile>();
        foreach (var doc in open)
        {
            var relative = Path.GetRelativePath(root, doc.Path).Replace('\\', '/');
            if (relative.StartsWith("../", StringComparison.Ordinal) || Path.IsPathRooted(relative)
                || relative.Split('/').Any(s => s.Length == 0 || s[0] == '.')
                || !OverlayExtensions.Contains(Path.GetExtension(relative), StringComparer.OrdinalIgnoreCase))
            {
                continue;
            }

            files.Add(new OverlayFile(relative, doc.Buffer.Text));
        }

        var overlay = new ProjectOverlay(files);
        return files.Count == 0 || overlay.Validate() is not null ? null : overlay;
    }

    private async Task StopAnalysesAsync()
    {
        foreach (var state in _projects.Values)
        {
            state.Cts?.Cancel();
        }

        foreach (var state in _projects.Values)
        {
            try
            {
                await state.Running.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    private async Task AnalyzeAsync(ProjectState state, Dictionary<string, int> versions, ProjectOverlay? overlay,
        CancellationToken ct)
    {
        try
        {
            // Strict-by-default would make every project that reads an unset variable one big PZ0103; the
            // variables a project needs are the runner's business, so the editor analyses them as placeholders.
            var result = await _host.AnalyzeAsync(
                state.Root, new AnalyzeOptions(Env: EnvPolicy.Permissive, BindSchemas: true, PartialOnCompileError: true,
                    Overlay: overlay), ct)
                .ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            var diagnostics = new List<Finding>(result.Errors.Select(e => new Finding(e, 1)));
            diagnostics.AddRange(result.Warnings.Select(w => new Finding(DiagnosticMapper.From(w), 2)));
            // A project that no longer compiles keeps the node names it last had, so ref() completion still has them.
            state.Manifest = result.Value is { Nodes.Count: 0 } partial && state.Manifest is { Nodes.Count: > 0 } last
                ? partial with { Nodes = last.Nodes }
                : result.Value ?? state.Manifest;
            state.Diagnostics = diagnostics;
            state.Sql = null;
            state.Overlay = overlay;
            state.AnalyzedVersions = versions;
            await PublishAsync(state, diagnostics, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            Log($"analysis of {state.Root} failed: {ex.GetType().Name}: {ex.Message}");
        }
    }

    private async Task PublishAsync(ProjectState state, List<Finding> diagnostics, CancellationToken ct)
    {
        var byUri = new Dictionary<string, JsonArray>(StringComparer.Ordinal);
        foreach (var finding in diagnostics)
        {
            var d = finding.Diagnostic;
            var file = d.Location?.File ?? d.File ?? "project.yml";
            var uri = UriForFile(state.Root, file);
            if (!byUri.TryGetValue(uri, out var list))
            {
                byUri[uri] = list = [];
            }

            list.Push(ToLsp(state.Root, d, finding.Severity));
        }

        // An open document always hears the outcome, an empty list included.
        foreach (var open in _docs.Values.Where(d => IsInside(state.Root, d.Path)))
        {
            byUri.TryAdd(open.Uri, []);
        }

        foreach (var uri in state.Published.Where(u => !byUri.ContainsKey(u)))
        {
            byUri[uri] = [];
        }

        state.Published = [.. byUri.Where(kv => kv.Value.Count > 0).Select(kv => kv.Key)];
        foreach (var (uri, list) in byUri)
        {
            ct.ThrowIfCancellationRequested();
            await NotifyAsync("textDocument/publishDiagnostics",
                new JsonObject { ["uri"] = uri, ["diagnostics"] = list }).ConfigureAwait(false);
        }
    }

    /// <summary>A file's URI as the client knows it: an open document keeps the URI it was opened under.</summary>
    private string UriForFile(string root, string file)
    {
        var path = Path.GetFullPath(Path.Combine(root, file));
        return _docs.Values.FirstOrDefault(d => d.Path == path)?.Uri ?? UriOf(path);
    }

    private static bool IsInside(string root, string path) =>
        path.StartsWith(root.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar, StringComparison.Ordinal);

    /// <summary>A text for a path: the open buffer when there is one, else the file, else nothing.</summary>
    private TextBuffer? BufferFor(string path)
    {
        if (_docs.Values.FirstOrDefault(d => d.Path == path) is { } open)
        {
            return open.Buffer;
        }

        try
        {
            return File.Exists(path) ? new TextBuffer(File.ReadAllText(path)) : null;
        }
        catch (IOException)
        {
            return null;
        }
    }

    /// <summary>Contracts positions are 1-based line and 1-based UTF-16 column, end exclusive; LSP is 0-based
    /// on both axes in the same unit, so the conversion is one subtraction. A diagnostic with only a line is
    /// that whole line; one with neither is the first line.</summary>
    private JsonObject RangeOf(string root, string file, DiagnosticRange? range, int? line)
    {
        if (range is { } r)
        {
            return LspRange(r.Start.Line - 1, r.Start.Col - 1, r.End.Line - 1, r.End.Col - 1);
        }

        var l = Math.Max((line ?? 1) - 1, 0);
        var text = BufferFor(Path.GetFullPath(Path.Combine(root, file)))?.Line(l) ?? "";
        return LspRange(l, 0, l, text.Length);
    }

    private static JsonObject LspRange(int startLine, int startChar, int endLine, int endChar) => new()
    {
        ["start"] = new JsonObject { ["line"] = Math.Max(startLine, 0), ["character"] = Math.Max(startChar, 0) },
        ["end"] = new JsonObject { ["line"] = Math.Max(endLine, 0), ["character"] = Math.Max(endChar, 0) },
    };

    private JsonObject ToLsp(string root, Diagnostic d, int severity)
    {
        var file = d.Location?.File ?? d.File ?? "project.yml";
        var message = d.Hint is null ? d.Message : $"{d.Message}\nnext: {d.Hint}";
        var lsp = new JsonObject
        {
            ["range"] = RangeOf(root, file, d.Location?.Range, d.Line),
            ["severity"] = severity,
            ["code"] = d.Code,
            ["source"] = "pz",
            ["message"] = message,
        };
        if (d.Related.Count > 0)
        {
            lsp["relatedInformation"] = new JsonArray([.. d.Related.Select(r => (JsonNode)new JsonObject
            {
                ["location"] = new JsonObject
                {
                    ["uri"] = UriForFile(root, r.File),
                    ["range"] = RangeOf(root, r.File, r.Range, null),
                },
                ["message"] = r.Message,
            })]);
        }

        if (d.Fingerprint is not null)
        {
            lsp["data"] = new JsonObject { ["fingerprint"] = d.Fingerprint };
        }

        return lsp;
    }

    private JsonNode? CodeActions(JsonObject? p)
    {
        var uri = p?["textDocument"]?["uri"]?.GetValue<string>();
        if (uri is null || PathOf(uri) is not { } path || StateFor(path) is not { } state)
        {
            return new JsonArray();
        }

        var range = p!["range"] as JsonObject;
        var (rs, re) = (Pos(range?["start"]), Pos(range?["end"]));
        var actions = new JsonArray();
        foreach (var finding in state.Diagnostics)
        {
            var d = finding.Diagnostic;
            var file = d.Location?.File ?? d.File ?? "project.yml";
            if (Path.GetFullPath(Path.Combine(state.Root, file)) != path || d.Fixes.Count == 0)
            {
                continue;
            }

            var dr = RangeOf(state.Root, file, d.Location?.Range, d.Line);
            if (Pos(dr["end"]).CompareTo(rs) < 0 || Pos(dr["start"]).CompareTo(re) > 0)
            {
                continue;
            }

            foreach (var fix in d.Fixes)
            {
                if (WorkspaceEditFor(state, fix) is not { } edit)
                {
                    continue;
                }

                actions.Push(new JsonObject
                {
                    ["title"] = fix.Title,
                    ["kind"] = "quickfix",
                    ["diagnostics"] = new JsonArray(ToLsp(state.Root, d, finding.Severity)),
                    ["isPreferred"] = d.Fixes.Count == 1,
                    ["edit"] = edit,
                });
            }
        }

        return actions;
    }

    private static (int Line, int Character) Pos(JsonNode? n) =>
        ((int?)n?["line"] ?? 0, (int?)n?["character"] ?? 0);

    /// <summary>The fix's edits as a <c>WorkspaceEdit</c>, or null when a file it edits is open at a version
    /// other than the one analysed: the ranges were computed for text the editor no longer has. A range-less
    /// edit creates its file.</summary>
    private JsonObject? WorkspaceEditFor(ProjectState state, DiagnosticFix fix)
    {
        var changes = new JsonArray();
        foreach (var group in fix.Edits.GroupBy(e => e.File, StringComparer.Ordinal))
        {
            var filePath = Path.GetFullPath(Path.Combine(state.Root, group.Key));
            var uri = UriForFile(state.Root, group.Key);
            var open = _docs.Values.FirstOrDefault(d => d.Path == filePath);
            if (open is not null && (!state.AnalyzedVersions.TryGetValue(open.Uri, out var v) || v != open.Version))
            {
                return null;
            }

            var edits = new JsonArray();
            foreach (var e in group)
            {
                if (e.Range is null)
                {
                    changes.Push(new JsonObject { ["kind"] = "create", ["uri"] = uri, ["options"] = new JsonObject { ["ignoreIfExists"] = true } });
                    edits.Push(new JsonObject { ["range"] = LspRange(0, 0, 0, 0), ["newText"] = e.NewText });
                }
                else
                {
                    var r = e.Range.Value;
                    edits.Push(new JsonObject
                    {
                        ["range"] = LspRange(r.Start.Line - 1, r.Start.Col - 1, r.End.Line - 1, r.End.Col - 1),
                        ["newText"] = e.NewText,
                    });
                }
            }

            changes.Push(new JsonObject
            {
                ["textDocument"] = new JsonObject { ["uri"] = uri, ["version"] = open?.Version },
                ["edits"] = edits,
            });
        }

        return new JsonObject { ["documentChanges"] = changes };
    }
}

internal static class PositionExtensions
{
    /// <summary>Adds a node without the generic <c>JsonArray.Add&lt;T&gt;</c>, which serializes arbitrary types by
    /// reflection and is neither trim- nor AOT-safe; every value here is already a <see cref="JsonNode"/>.</summary>
    public static void Push(this JsonArray array, JsonNode? node) => array.Add(node);

    public static int CompareTo(this (int Line, int Character) a, (int Line, int Character) b) =>
        a.Line != b.Line ? a.Line.CompareTo(b.Line) : a.Character.CompareTo(b.Character);
}
