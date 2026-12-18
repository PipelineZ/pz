using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp.Handlers;

internal static partial class AuthoringTools
{
    /// <summary>pz_apply_fix: applies one fix of one diagnostic the project reports right now. The diagnostic is
    /// named by <paramref name="fingerprint"/>, or by <paramref name="code"/> with the <paramref name="file"/> and
    /// <paramref name="line"/> it was reported at; the project is loaded and compiled again for every call, so a
    /// diagnostic the files no longer produce is refused (PZ0614), never applied from memory. The fix's edits are
    /// range edits applied to every file or none (<see cref="FixApplier"/>), unlike the whole-file rewrites the other
    /// authoring tools do, so comments and layout are untouched. Self-verifies like the other mutations.</summary>
    internal static async Task<string> ApplyFixAsync(
        string projectDir, string? fingerprint, string? code, string? file, int? line, int fixIndex,
        PzHost pz, CancellationToken ct)
    {
        if (fingerprint is null && code is null)
        {
            return ToolEnvelope.Errors(
                [new PzError(PzErrorCode.FixNotApplicable,
                    "pz_apply_fix needs either `fingerprint` or `code` (with `file` and `line`) to know which diagnostic to fix.",
                    null, null, "copy fingerprint, or code/file/line, from a diagnostic pz_validate or pz_compile reported")],
                applied: false);
        }

        var found = await DiagnoseAsync(projectDir, pz).ConfigureAwait(false);
        var matches = found.Where(d => d.Fixes.Count > 0 && Matches(d, fingerprint, code, file, line)).ToList();
        if (matches.Count != 1)
        {
            var why = matches.Count == 0
                ? "no diagnostic with a fix matches what was named -- the project no longer reports it, or it has no fix"
                : $"{matches.Count} diagnostics with a fix match what was named -- add `file` and `line` to pick one";
            return ToolEnvelope.Errors(
                [new PzError(PzErrorCode.FixNotApplicable, $"the fix was not applied: {why}.", null, null,
                    "run pz_validate again and copy the diagnostic it reports now")],
                applied: false);
        }

        var diagnostic = matches[0];
        if (fixIndex < 0 || fixIndex >= diagnostic.Fixes.Count)
        {
            return ToolEnvelope.Errors(
                [new PzError(PzErrorCode.FixNotApplicable,
                    $"the fix was not applied: fix_index {fixIndex} is out of range ({diagnostic.Fixes.Count} fixes).",
                    null, null, $"use a fix_index from 0 to {diagnostic.Fixes.Count - 1}")],
                applied: false);
        }

        var fix = diagnostic.Fixes[fixIndex];
        var applied = FixApplier.Apply(projectDir, fix);
        if (applied.Error is { } error)
        {
            return ToolEnvelope.Errors([error], applied: false);
        }

        return await FinishWithSelfVerifyAsync(projectDir, pz, ct, json =>
        {
            json.WriteStartObject("result");
            json.WriteString("fix", fix.Title);
            json.WriteString("code", diagnostic.Code);
            EnvelopeJson.WriteStringArray(json, "files", applied.Files);
            json.WriteEndObject();
        }).ConfigureAwait(false);
    }

    /// <summary>Every error and warning the project reports at load and compile, with the fixes they carry.</summary>
    private static async Task<List<Diagnostic>> DiagnoseAsync(string projectDir, PzHost pz)
    {
        var found = new List<Diagnostic>();
        var opened = pz.Open(projectDir, new OpenOptions(null, OnMessage: null));
        if (!opened.Ok)
        {
            found.AddRange(opened.Errors);
            return found;
        }

        await using var session = opened.Value!;
        var compile = session.Compile();
        found.AddRange(compile.Errors);
        found.AddRange(compile.Warnings.Select(DiagnosticMapper.From));
        return found;
    }

    private static bool Matches(Diagnostic d, string? fingerprint, string? code, string? file, int? line)
    {
        if (fingerprint is not null && d.Fingerprint != fingerprint)
        {
            return false;
        }

        if (code is not null && !string.Equals(d.Code, code, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (file is not null && (d.Location?.File ?? d.File) != file)
        {
            return false;
        }

        return line is null || (d.Location?.Range?.Start.Line ?? d.Line) == line;
    }
}
