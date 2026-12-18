using System.Security.Cryptography;
using System.Text;
using Pz.Contracts;
using Pz.Core.Artifacts;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>What <see cref="FixApplier.Apply"/> did: the project-relative files it wrote (created or edited), or
/// the reason it wrote nothing.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record FixApplyResult(IReadOnlyList<string> Files, Diagnostic? Error)
{
    public bool Applied => Error is null;
}

/// <summary>Applies one fix's range edits to a project directory: all files or none. Every file is read first and the
/// edits are applied in memory, so an edit outside the text, two overlapping edits, a file to create that exists, or a
/// path outside the project refuse the fix before anything is written; each file is read again just before it is
/// written, and a file that changed in between refuses the fix too (the fix was computed for the old text). A
/// failure while writing puts every file already written back.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class FixApplier
{
    public static FixApplyResult Apply(string projectDir, DiagnosticFix fix)
    {
        var root = Path.GetFullPath(projectDir);
        var plan = new List<Staged>();
        foreach (var group in fix.Edits.GroupBy(e => e.File, StringComparer.Ordinal))
        {
            var path = Path.GetFullPath(Path.Combine(root, group.Key));
            if (!Inside(root, path) || Path.IsPathRooted(group.Key) || group.Key.Split('/', '\\').Contains(".pz"))
            {
                return Refused($"the edit names '{group.Key}', which is not a file inside the project");
            }

            var edits = group.ToList();
            if (edits.Any(e => e.Range is null))
            {
                if (edits.Count != 1)
                {
                    return Refused($"'{group.Key}' is created by one edit and cannot take others");
                }

                if (File.Exists(path))
                {
                    return Refused($"'{group.Key}' already exists, so the fix that creates it no longer applies");
                }

                plan.Add(new Staged(group.Key, path, null, Encoding.UTF8.GetBytes(edits[0].NewText)));
                continue;
            }

            if (!File.Exists(path))
            {
                return Refused($"'{group.Key}' no longer exists");
            }

            var original = File.ReadAllBytes(path);
            var bom = original.AsSpan().StartsWith(Encoding.UTF8.GetPreamble());
            var text = new UTF8Encoding(false).GetString(original, bom ? 3 : 0, original.Length - (bom ? 3 : 0));
            var edited = PzText.Apply(text, edits.Select(e => new PzEdit(e.File, ToSpan(e.Range), e.NewText)));
            if (edited is null)
            {
                return Refused($"the edits to '{group.Key}' no longer fit its text (it changed since the diagnostic was reported)");
            }

            var bytes = new UTF8Encoding(bom).GetBytes(edited);
            plan.Add(new Staged(group.Key, path, original, bom ? [.. Encoding.UTF8.GetPreamble(), .. bytes] : bytes));
        }

        foreach (var staged in plan.Where(s => s.Original is not null))
        {
            if (!SHA256.HashData(File.ReadAllBytes(staged.Path)).AsSpan().SequenceEqual(SHA256.HashData(staged.Original!)))
            {
                return Refused($"'{staged.File}' changed while the fix was being prepared");
            }
        }

        var written = new List<Staged>();
        try
        {
            foreach (var staged in plan)
            {
                Directory.CreateDirectory(Path.GetDirectoryName(staged.Path)!);
                AtomicFile.Write(staged.Path, stream => stream.Write(staged.Content));
                written.Add(staged);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            foreach (var staged in written)
            {
                if (staged.Original is null)
                {
                    File.Delete(staged.Path);
                }
                else
                {
                    AtomicFile.Write(staged.Path, stream => stream.Write(staged.Original));
                }
            }

            return Refused($"writing '{plan[written.Count].File}' failed ({ex.Message}); nothing was changed");
        }

        return new FixApplyResult([.. plan.Select(s => s.File)], null);
    }

    private static PzSpan? ToSpan(DiagnosticRange? range) => range is { } r
        ? new PzSpan(new PzPosition(r.Start.Line, r.Start.Col), new PzPosition(r.End.Line, r.End.Col))
        : null;

    private static bool Inside(string root, string path) =>
        path.StartsWith(root.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar,
            OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal);

    private static FixApplyResult Refused(string why) => new([], new Diagnostic(PzErrorCode.FixNotApplicable,
        $"the fix was not applied: {why}.", null, null,
        "nothing was written; run validate again and apply the fix of the diagnostic it reports now"));

    private sealed record Staged(string File, string Path, byte[]? Original, byte[] Content);
}
