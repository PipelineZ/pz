using System.Text;
using System.Text.RegularExpressions;
using Pz.Contracts;
using Pz.Host;

namespace Pz.Cli.Rendering;

/// <summary>The console text of an error or warning. For a person (the default) it reads like a compiler:
/// <code>
/// error PZ0120: engine: unknown key 'thread'
///   --> project.yml:13:3
///    |
/// 13 |   thread: 2
///    |   ^^^^^^
///    = hint: engine: accepts: ...
///    = fix: rename `thread` to `threads` (pz validate --fix applies it)
/// </code>
/// The location is <c>file:line:col</c> when the diagnostic carries a range, else <c>file:line</c> or <c>file</c>;
/// the frame is left out when the file cannot be read. In machine mode (<c>--log-format json</c>, a consumer that
/// reads stderr line by line) every diagnostic stays the one line it has always been,
/// <c>error CODE: message (file:line), hint: ...</c>.</summary>
internal static partial class DiagnosticConsole
{
    /// <summary>What the renderer needs from the invocation: the project directory a diagnostic's project-relative
    /// file is read from, and whether the output is for a machine.</summary>
    internal sealed record Settings(string? ProjectDir, bool Compact);

    private static readonly AsyncLocal<Settings?> Current = new();

    /// <summary>The settings of the verb being run; outside a verb (a test calling a helper directly) the project
    /// directory is the current directory and the output is for a person.</summary>
    internal static Settings Active => Current.Value ?? new Settings(null, false);

    /// <summary>Sets <see cref="Active"/> for the rest of the current async flow.</summary>
    internal static void Use(Settings? settings) => Current.Value = settings;

    /// <summary>The fix <c>pz validate --fix</c> applies for a diagnostic: its only fix, when that fix is one range
    /// edit of an existing file. A diagnostic with several fixes asks for a choice, so it has none.</summary>
    internal static DiagnosticFix? SafeFix(Diagnostic d) =>
        d.Fixes is [{ Edits: [{ Range: not null }] } only] ? only : null;

    /// <summary>An error, rendered for <see cref="Active"/>. <paramref name="allFixes"/> (<c>--show-fixes</c>)
    /// lists every fix; by default a person sees the first one.</summary>
    internal static string Error(Diagnostic d, bool allFixes = false) => Render("error", d, Active, allFixes);

    /// <summary>A warning, rendered for <see cref="Active"/>.</summary>
    internal static string Warning(Diagnostic d) => Render("warning", d, Active, allFixes: false);

    internal static string Render(string severity, Diagnostic d, Settings settings, bool allFixes)
    {
        var sb = new StringBuilder();
        if (settings.Compact)
        {
            if (severity == "error")
            {
                sb.Append("error ").Append(DiagnosticText.Format(d));
                if (allFixes)
                {
                    foreach (var fix in d.Fixes)
                    {
                        sb.Append('\n').Append("  fix: ").Append(fix.Title);
                    }
                }
            }
            else
            {
                // The warning line keeps the shape it has always had: `warning: CODE message (file), hint: ...`.
                sb.Append("warning: ").Append(d.Code).Append(' ').Append(d.Message);
                if (d.File is not null)
                {
                    sb.Append(" (").Append(d.File).Append(')');
                }

                if (d.Hint is not null)
                {
                    sb.Append(", hint: ").Append(d.Hint);
                }
            }

            return sb.ToString();
        }

        sb.Append(severity).Append(' ').Append(d.Code).Append(": ").Append(d.Message);
        var range = d.Location?.Range;
        var frame = range is { } r && d.File is not null ? Frame(d.File, r, settings.ProjectDir) : null;
        var gutter = new string(' ', frame?.Number.Length ?? 1);
        if (d.File is not null)
        {
            sb.Append('\n').Append(gutter).Append("--> ").Append(d.File);
            if (range is { } at)
            {
                sb.Append(':').Append(at.Start.Line).Append(':').Append(at.Start.Col);
            }
            else if (d.Line is not null)
            {
                sb.Append(':').Append(d.Line);
            }
        }

        if (frame is not null)
        {
            sb.Append('\n').Append(gutter).Append(" |");
            sb.Append('\n').Append(frame.Number).Append(" | ").Append(frame.Text);
            sb.Append('\n').Append(gutter).Append(" | ").Append(frame.Carets);
        }

        if (d.Hint is not null)
        {
            sb.Append('\n').Append(gutter).Append(" = hint: ").Append(d.Hint);
        }

        // `pz validate --fix` applies the fixes of errors only, so only an error's fix says it does.
        var safe = severity == "error" ? SafeFix(d) : null;
        if (allFixes)
        {
            foreach (var fix in d.Fixes)
            {
                sb.Append('\n').Append(gutter).Append(" = fix: ").Append(Title(fix));
                if (ReferenceEquals(fix, safe))
                {
                    sb.Append(" (pz validate --fix applies it)");
                }
            }
        }
        else if (d.Fixes.Count > 0)
        {
            sb.Append('\n').Append(gutter).Append(" = fix: ").Append(Title(d.Fixes[0]));
            if (safe is not null)
            {
                sb.Append(" (pz validate --fix applies it)");
            }
            else if (d.Fixes.Count > 1)
            {
                sb.Append($" ({d.Fixes.Count - 1} more: pz validate --show-fixes)");
            }
        }

        return sb.ToString();
    }

    /// <summary>Where a run failure points, for the lines under a failed node: <c>--&gt; file:line:col</c> and, when the
    /// diagnostic has a range and the file can be read, the code frame (masked as every frame is). Empty when the
    /// diagnostic names no file.</summary>
    internal static IReadOnlyList<string> Location(Diagnostic d, Settings settings)
    {
        if (d.File is null)
        {
            return [];
        }

        var range = d.Location?.Range;
        var frame = range is { } r ? Frame(d.File, r, settings.ProjectDir) : null;
        var gutter = new string(' ', frame?.Number.Length ?? 1);
        var at = range is { } start ? $":{start.Start.Line}:{start.Start.Col}" : d.Line is { } line ? $":{line}" : "";
        var lines = new List<string> { $"{gutter}--> {d.File}{at}" };
        if (frame is not null)
        {
            lines.Add($"{gutter} |");
            lines.Add($"{frame.Number} | {frame.Text}");
            lines.Add($"{gutter} | {frame.Carets}");
        }

        return lines;
    }

    /// <summary>A fix title as the tail of a <c>fix:</c> line: <c>Rename `a` to `b`</c> reads <c>rename `a` to `b`</c>.</summary>
    private static string Title(DiagnosticFix fix) =>
        fix.Title.Length > 1 && char.IsUpper(fix.Title[0]) && char.IsLower(fix.Title[1])
            ? char.ToLowerInvariant(fix.Title[0]) + fix.Title[1..]
            : fix.Title;

    private sealed record FrameLines(string Number, string Text, string Carets);

    /// <summary>The range's first line and a caret under the range (to the end of that line when the range spans
    /// lines). Null when the file cannot be read or the range lies outside it: the location line still says where.</summary>
    private static FrameLines? Frame(string file, DiagnosticRange range, string? projectDir)
    {
        string[] lines;
        try
        {
            var path = Path.IsPathRooted(file) ? file : Path.Combine(projectDir ?? Directory.GetCurrentDirectory(), file);
            if (!File.Exists(path))
            {
                return null;
            }

            lines = File.ReadAllText(path).Split('\n');
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            return null;
        }

        var lineNo = range.Start.Line;
        if (lineNo < 1 || lineNo > lines.Length)
        {
            return null;
        }

        var raw = lines[lineNo - 1].TrimEnd('\r');
        var start = Math.Clamp(range.Start.Col - 1, 0, raw.Length);
        var end = range.End.Line == range.Start.Line ? Math.Clamp(range.End.Col - 1, start, raw.Length) : raw.Length;
        var text = Mask(raw);
        if (text != raw)
        {
            // A masked value changes the line's length; keep the carets on the text that is shown.
            start = Math.Min(start, text.Length);
            end = Math.Min(end, text.Length);
        }

        var carets = new StringBuilder();
        for (var i = 0; i < start; i++)
        {
            carets.Append(text[i] == '\t' ? '\t' : ' ');
        }

        carets.Append('^', Math.Max(1, end - start));
        return new FrameLines(lineNo.ToString(System.Globalization.CultureInfo.InvariantCulture), text.TrimEnd(),
            carets.ToString());
    }

    /// <summary>A frame line never shows a credential, whatever the file: a URL's userinfo prints as <c>***@</c>, and
    /// from the first <c>key: value</c>, <c>key=value</c> or <c>KEY 'value'</c> whose key names a credential (the
    /// classifier the MCP credential guard uses, header words included) the rest of the line prints as <c>***</c>,
    /// unless that value is exactly one <c>${VAR}</c> reference. Masking too much only hides context; masking too
    /// little prints a secret, so the rule leans to the first.</summary>
    internal static string Mask(string line)
    {
        var masked = UrlUserInfo().Replace(line, "$1***@");
        foreach (Match pair in KeyBeforeValue().Matches(masked))
        {
            var valueAt = pair.Index + pair.Length;
            if (IsSecretKey(pair.Groups["key"].Value) && !OneReference().IsMatch(masked[valueAt..]))
            {
                return masked[..valueAt] + "***";
            }
        }

        return masked;
    }

    /// <summary>A key that names a credential: the MCP credential guard's classifier (header words included), or, as
    /// a fallback that leans to masking, a key that merely contains a strong credential word (<c>dbpassword</c>,
    /// <c>sas</c>, <c>mytoken</c>).</summary>
    private static bool IsSecretKey(string key) =>
        Pz.Mcp.Handlers.CredentialGuard.IsSecretKey(key, "headers") ||
        StrongSecretWords.Any(w => key.Replace("-", "_", StringComparison.Ordinal).Contains(w, StringComparison.OrdinalIgnoreCase));

    private static readonly string[] StrongSecretWords =
    [
        "password", "passwd", "pwd", "secret", "token", "credential", "sas", "apikey", "api_key", "access_key",
        "account_key", "accountkey", "private_key", "privatekey", "connectionstring", "connection_string",
    ];

    /// <summary>A URL's userinfo, up to the last <c>@</c> before whitespace or a quote, so a password holding
    /// <c>/</c> or <c>@</c> is masked whole.</summary>
    [GeneratedRegex(@"([A-Za-z][A-Za-z0-9+.-]*://)[^\s'""]*@")]
    private static partial Regex UrlUserInfo();

    /// <summary>A key and its separator, the value starting right after the match: <c>password: </c>,
    /// <c>Password=</c>, <c>"token" : </c>, or a SQL keyword followed by a quoted literal (<c>SECRET '</c>).</summary>
    [GeneratedRegex(@"(?<key>[A-Za-z_][A-Za-z0-9_-]*)[""']?[ \t]*(?:[:=][ \t]*|[ \t]+(?=['""]))(?=\S)")]
    private static partial Regex KeyBeforeValue();

    /// <summary>A value that is one <c>${VAR}</c> reference and nothing more: optional quotes, then the end of the
    /// line or a whitespace-separated <c># comment</c>. <c>${DB_PASSWORD}</c> is safe to show; <c>${PREFIX}literal</c>,
    /// <c>${X},secret</c> and <c>${X}}secret</c> are not.</summary>
    [GeneratedRegex(@"^[""']?\$\{[A-Za-z0-9_.:-]*\}[""']?[ \t]*(?:$|(?<=[ \t])#.*$)")]
    private static partial Regex OneReference();
}
