using System.Diagnostics.CodeAnalysis;
using System.Text;
using Pz.Contracts;
using Pz.Core.Fmt;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary><paramref name="Paths"/> restricts formatting to these files or directories (absolute, or relative to the
/// project directory); null formats the whole project. A kwarg move needs the call's file and connections.yml both in
/// scope. <paramref name="Force"/> formats a project that does not compile: key order only, with no moves and no
/// equivalence check.</summary>
[Experimental("PZHOST001")]
public sealed record FmtOptions(IReadOnlyList<string>? Paths = null, bool Force = false);

/// <summary>One file <c>pz fmt</c> would change: the unified diff and the single edit (the fix shape: project-relative file,
/// range, new text) that turns the file into its formatted form.</summary>
[Experimental("PZHOST001")]
public sealed record FmtFileChange(string File, string Diff, DiagnosticEdit Edit);

/// <summary>The outcome of planning a format: the files that change, the options it moved and what it left alone (each with its
/// reason).</summary>
[Experimental("PZHOST001")]
public sealed record FmtReport(
    IReadOnlyList<FmtFileChange> Changes, IReadOnlyList<string> Moved, IReadOnlyList<string> Kept)
{
    public bool Clean => Changes.Count == 0;

    /// <summary>All edits as one fix, applicable with <see cref="FixApplier.Apply"/>.</summary>
    public DiagnosticFix Fix => new("pz fmt", [.. Changes.Select(c => c.Edit)]);
}

public sealed partial class PzHost
{
    private static readonly string[] CopiedExtensions = [".yml", ".yaml", ".sql", ".json", ".env"];
    private static readonly string[] SkippedDirectories = [".pz", ".git", "bin", "obj", "node_modules"];

    /// <summary>Plans a format of the project: key order in connections.yml and sidecars, and the move of constant call options
    /// into connections.yml. Writes nothing. Before it reports a change it compiles the formatted project in a scratch copy and
    /// requires the same manifest (node ids and options included) and a second plan with nothing left to do; a plan with moves
    /// that fails that is retried without them, and one that still fails is refused (PZ0615).</summary>
    public HostResult<FmtReport> Fmt(string projectDir, FmtOptions? options = null)
    {
        options ??= new FmtOptions();
        var dir = Path.GetFullPath(projectDir);
        if (ResolveFmtScope(dir, options.Paths, out var scope) is { } scopeError)
        {
            return Failure(scopeError);
        }

        var baseline = AnalyzeCompile(dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));
        if (baseline.Failed is { } failed && !options.Force)
        {
            return new HostResult<FmtReport>(null, failed.Errors, failed.Messages, failed.IsFatal);
        }

        var compiled = baseline.Failed is null;
        var plan = PlanFmt(dir, scope, compiled ? baseline : null);
        if (plan.Changed.Count > 0 && compiled && GuardFmt(dir, scope, plan, baseline) is { } unsafeMessage)
        {
            if (plan.Moved.Count == 0)
            {
                return Failure(unsafeMessage);
            }

            var withoutMoves = PlanFmt(dir, scope, null);
            if (withoutMoves.Changed.Count > 0 && GuardFmt(dir, scope, withoutMoves, baseline) is { } stillUnsafe)
            {
                return Failure(stillUnsafe);
            }

            plan = withoutMoves with
            {
                Kept = [.. withoutMoves.Kept, .. plan.Moved.Select(m => m + " -- kept: the move would change the compiled project")],
            };
        }

        var changes = new List<FmtFileChange>();
        foreach (var (file, formatted) in plan.Changed.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            var original = plan.Originals[file];
            changes.Add(new FmtFileChange(file, UnifiedDiff.Make(file, original, formatted), WholeEdit(file, original, formatted)));
        }

        var messages = baseline.Messages;
        return new HostResult<FmtReport>(new FmtReport(changes, plan.Moved, plan.Kept), [], messages);
    }

    /// <summary>Writes a <see cref="FmtReport"/>'s edits: every file or none, line endings and byte-order marks kept.</summary>
    public FixApplyResult ApplyFmt(string projectDir, FmtReport report) => FixApplier.Apply(projectDir, report.Fix);

    private static HostResult<FmtReport> Failure(string message) =>
        new(null, [DiagnosticMapper.From(new PzError(PzErrorCode.FmtUnsafe, message, null, null,
            "nothing was written; run `pz fmt --check --explain` to see the edits and report this project"))], []);

    private sealed record FmtPlan(
        IReadOnlyDictionary<string, string> Originals, IReadOnlyDictionary<string, string> Changed,
        IReadOnlyList<string> Moved, IReadOnlyList<string> Kept);

    private static FmtPlan PlanFmt(string dir, IReadOnlyList<string> scope, AnalyzeStage? stage)
    {
        var originals = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var file in scope)
        {
            originals[file] = ReadText(Path.Combine(dir, file));
        }

        var texts = new Dictionary<string, string>(originals, StringComparer.Ordinal);
        var moved = new List<string>();
        var kept = new List<string>();
        if (stage is { Dag: { } dag })
        {
            var moves = KwargMover.Plan(dag.CallSites, dag.Connections, texts);
            foreach (var (file, text) in moves.Changed)
            {
                texts[file] = text;
            }

            moved.AddRange(moves.Moved);
            kept.AddRange(moves.Kept);
        }

        foreach (var file in scope.Where(f => f.EndsWith(".yml", StringComparison.Ordinal)))
        {
            var kind = file == "connections.yml" ? FmtFileKind.Connections : FmtFileKind.Sidecar;
            var result = KeyOrderFormatter.Format(texts[file], kind, file);
            texts[file] = result.Text;
            kept.AddRange(result.Kept);
        }

        var changed = texts.Where(kv => !string.Equals(kv.Value, originals[kv.Key], StringComparison.Ordinal))
            .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
        return new FmtPlan(originals, changed, moved, kept);
    }

    /// <summary>Null when applying <paramref name="plan"/> to a scratch copy compiles to the same manifest and a second plan
    /// there has nothing to do; otherwise why not.</summary>
    private static string? GuardFmt(string dir, IReadOnlyList<string> scope, FmtPlan plan, AnalyzeStage baseline)
    {
        var scratch = Path.Combine(Path.GetTempPath(), "pz-fmt-" + Guid.NewGuid().ToString("N"));
        try
        {
            CopyProject(dir, scratch);
            foreach (var (file, text) in plan.Changed)
            {
                var path = Path.Combine(scratch, file);
                Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                File.WriteAllBytes(path, new UTF8Encoding(false).GetBytes(text));
            }

            var after = AnalyzeCompile(scratch, new AnalyzeOptions(Env: EnvPolicy.Permissive));
            if (after.Failed is not null)
            {
                return "the formatted project no longer compiles: " + string.Join("; ", after.Failed.Errors.Select(e => e.Message));
            }

            if (!SameManifest(baseline, dir, after, scratch))
            {
                return "the formatted project compiles to a different manifest (a node id or an option changed)";
            }

            var second = PlanFmt(scratch, scope, after);
            return second.Changed.Count == 0 ? null : "formatting did not reach a fixed point: a second pass would still change " +
                string.Join(", ", second.Changed.Keys.Order(StringComparer.Ordinal));
        }
        finally
        {
            if (Directory.Exists(scratch))
            {
                Directory.Delete(scratch, recursive: true);
            }
        }
    }

    private static bool SameManifest(AnalyzeStage a, string dirA, AnalyzeStage b, string dirB)
    {
        static byte[] Bytes(AnalyzeStage s, string dir) => ManifestJson.Write(
            ManifestBuilder.Build(s.Loaded!, s.Anchored!, s.Dag!, s.Notices, s.Referenced, dir) with { Project = "" });
        return Bytes(a, dirA).AsSpan().SequenceEqual(Bytes(b, dirB));
    }

    private static void CopyProject(string from, string to)
    {
        Directory.CreateDirectory(to);
        foreach (var file in Directory.EnumerateFiles(from))
        {
            if (CopiedExtensions.Contains(Path.GetExtension(file), StringComparer.OrdinalIgnoreCase))
            {
                File.Copy(file, Path.Combine(to, Path.GetFileName(file)));
            }
        }

        foreach (var sub in Directory.EnumerateDirectories(from))
        {
            if (!SkippedDirectories.Contains(Path.GetFileName(sub), StringComparer.OrdinalIgnoreCase))
            {
                CopyProject(sub, Path.Combine(to, Path.GetFileName(sub)));
            }
        }
    }

    /// <summary>The files in scope as project-relative paths: connections.yml, the sidecars and the pipeline SQL, limited to
    /// <paramref name="paths"/> when given. Returns an error message when a path is outside the project or matches nothing.</summary>
    private static string? ResolveFmtScope(string dir, IReadOnlyList<string>? paths, out List<string> scope)
    {
        var all = new List<string>();
        if (File.Exists(Path.Combine(dir, "connections.yml")))
        {
            all.Add("connections.yml");
        }

        var pipelines = Path.Combine(dir, "pipelines");
        if (Directory.Exists(pipelines))
        {
            foreach (var file in Directory.EnumerateFiles(pipelines, "*", SearchOption.AllDirectories))
            {
                var relative = Path.GetRelativePath(dir, file).Replace('\\', '/');
                var inConfigs = relative.StartsWith("pipelines/configs/", StringComparison.Ordinal);
                if ((inConfigs && file.EndsWith(".yml", StringComparison.Ordinal) && !relative["pipelines/configs/".Length..].Contains('/')) ||
                    (!inConfigs && file.EndsWith(".sql", StringComparison.OrdinalIgnoreCase)))
                {
                    all.Add(relative);
                }
            }
        }

        all.Sort(StringComparer.Ordinal);
        scope = all;
        if (paths is not { Count: > 0 })
        {
            return null;
        }

        var kept = new HashSet<string>(StringComparer.Ordinal);
        foreach (var path in paths)
        {
            var full = Path.GetFullPath(Path.Combine(dir, path));
            var relative = Path.GetRelativePath(dir, full).Replace('\\', '/');
            if (relative == ".." || relative.StartsWith("../", StringComparison.Ordinal) || Path.IsPathRooted(relative))
            {
                return $"'{path}' is not inside the project directory";
            }

            var matched = all.Where(f => relative == "." || f == relative || f.StartsWith(relative + "/", StringComparison.Ordinal)).ToList();
            if (matched.Count == 0)
            {
                return $"'{path}' is not connections.yml, a pipeline SQL file, a sidecar or a directory holding them";
            }

            kept.UnionWith(matched);
        }

        scope = [.. all.Where(kept.Contains)];
        return null;
    }

    private static string ReadText(string path)
    {
        var bytes = File.ReadAllBytes(path);
        var bom = bytes.AsSpan().StartsWith(Encoding.UTF8.GetPreamble());
        return new UTF8Encoding(false).GetString(bytes, bom ? 3 : 0, bytes.Length - (bom ? 3 : 0));
    }

    /// <summary>One edit replacing the span from the first to the last differing character.</summary>
    private static DiagnosticEdit WholeEdit(string file, string before, string after)
    {
        var prefix = 0;
        var max = Math.Min(before.Length, after.Length);
        while (prefix < max && before[prefix] == after[prefix])
        {
            prefix++;
        }

        var suffix = 0;
        while (suffix < max - prefix && before[^(suffix + 1)] == after[^(suffix + 1)])
        {
            suffix++;
        }

        var table = new PzText(before);
        var span = table.SpanOf(prefix, before.Length - suffix);
        return new DiagnosticEdit(file,
            new DiagnosticRange(new DiagnosticPosition(span.Start.Line, span.Start.Col), new DiagnosticPosition(span.End.Line, span.End.Col)),
            after[prefix..(after.Length - suffix)]);
    }
}
