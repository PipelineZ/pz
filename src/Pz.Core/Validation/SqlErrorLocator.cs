using System.Text.RegularExpressions;

namespace Pz.Core.Validation;

/// <summary>Maps a DuckDB error position back onto the pipeline file a person wrote. DuckDB marks the position of a
/// parser, binder, catalog or conversion error with a context block: a <c>LINE n: &lt;statement line&gt;</c> line and a
/// caret line under it. That block is read here before the message is sanitized, and only its line number and caret
/// columns leave this class: the statement text it echoes never does.
///
/// The executed statement is the rendered pipeline wrapped in a one-line prefix, and the rendered pipeline is the
/// template with its <c>{{ }}</c> calls expanded, its leading <c>INSERT INTO {{ sink() }}</c> stripped and any inlined
/// ephemeral CTEs prepended. So a rendered line is matched to a template line by aligning the two texts from their
/// end, and accepted only when the template line is compatible with it (equal, or its text outside <c>{{ }}</c>
/// appears in order in the rendered line); otherwise the one template line identical to it, when there is exactly one.
/// A caller passes only SQL that is the pipeline's own render: a statement pz rewrote no longer lines up.
/// Anything else reports no line: a wrong line costs more than a missing one.</summary>
public static partial class SqlErrorLocator
{
    /// <summary>The template position of the error in <paramref name="engineMessage"/>, or null when the message
    /// carries no position or the position cannot be mapped with certainty.</summary>
    /// <param name="engineMessage">The raw engine message, before any sanitizing.</param>
    /// <param name="statement">The statement DuckDB executed.</param>
    /// <param name="prefixLength">How many characters of <paramref name="statement"/>'s first line come before the
    /// rendered SQL (the <c>CREATE OR REPLACE TABLE ... AS (</c> wrapper).</param>
    /// <param name="renderedSql">The rendered SQL inside the wrapper.</param>
    /// <param name="templateSql">The pipeline file's text.</param>
    public static PzSpan? Locate(string engineMessage, string statement, int prefixLength, string renderedSql,
        string templateSql)
    {
        ArgumentNullException.ThrowIfNull(engineMessage);
        if (ReadMarker(engineMessage) is not { } marker)
        {
            return null;
        }

        var statementLines = SplitLines(statement);
        if (marker.Line < 1 || marker.Line > statementLines.Length)
        {
            return null;
        }

        // The caret's columns on the statement line. DuckDB shows a window of a long line between "..." markers, so
        // the shown text is located in the real line to turn a column of the window into a column of the line.
        var statementLine = statementLines[marker.Line - 1];
        var shown = marker.Shown;
        var shownStart = marker.CaretStart;
        if (shown.StartsWith("...", StringComparison.Ordinal))
        {
            shown = shown[3..];
            shownStart -= 3;
        }

        if (shown.EndsWith("...", StringComparison.Ordinal))
        {
            shown = shown[..^3];
        }

        var at = shown.Length == 0 ? -1 : statementLine.IndexOf(shown, StringComparison.Ordinal);
        if (at < 0 || statementLine.IndexOf(shown, at + 1, StringComparison.Ordinal) >= 0)
        {
            return null;
        }

        var caretStart = at + shownStart;
        var caretEnd = caretStart + marker.CaretLength;

        // Statement line n is rendered line n; only the first line carries the wrapper prefix.
        var renderedLines = SplitLines(renderedSql);
        var renderedLineIndex = marker.Line - 1;
        if (renderedLineIndex >= renderedLines.Length)
        {
            return null;
        }

        if (renderedLineIndex == 0)
        {
            caretStart -= prefixLength;
            caretEnd -= prefixLength;
        }

        var renderedLine = renderedLines[renderedLineIndex];
        if (caretStart < 0 || caretStart > renderedLine.Length)
        {
            return null;
        }

        caretEnd = Math.Clamp(caretEnd, caretStart, renderedLine.Length);

        var templateLines = SplitLines(Normalize(templateSql));
        var renderedTrimmed = SplitLines(Normalize(renderedSql));
        var templateIndex = MatchTemplateLine(renderedLineIndex, renderedLine, renderedTrimmed.Length, templateLines);
        if (templateIndex is not { } t)
        {
            return null;
        }

        var templateLine = templateLines[t];
        var (startCol, endCol) = MapColumns(templateLine, renderedLine, caretStart, caretEnd);
        return new PzSpan(new PzPosition(t + 1, startCol + 1), new PzPosition(t + 1, endCol + 1));
    }

    /// <summary>The <c>LINE n:</c> marker, the text DuckDB shows after it and the caret span under that text (offsets
    /// into the shown text). Null when the message has no marker or no caret line.</summary>
    internal static (int Line, string Shown, int CaretStart, int CaretLength)? ReadMarker(string message)
    {
        var lines = message.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');
        for (var i = 0; i < lines.Length - 1; i++)
        {
            var match = LineMarker().Match(lines[i]);
            if (!match.Success)
            {
                continue;
            }

            var textStart = match.Length;
            var carets = lines[i + 1];
            var first = carets.IndexOf('^', StringComparison.Ordinal);
            if (first < textStart)
            {
                return null;
            }

            var length = 0;
            while (first + length < carets.Length && carets[first + length] == '^')
            {
                length++;
            }

            if (!int.TryParse(match.Groups["n"].Value, System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture, out var line))
            {
                return null;
            }

            var shown = lines[i][textStart..];
            var caretStart = first - textStart;
            // DuckDB pads the caret by display width; past a wide, combining or control character that is not a
            // UTF-16 offset any more, so point at the whole shown line instead.
            if (shown[..Math.Min(caretStart, shown.Length)].Any(c => c > '~' || c < ' '))
            {
                var indent = shown.Length - shown.TrimStart().Length;
                return (line, shown, indent, Math.Max(1, shown.TrimEnd().Length - indent));
            }

            return (line, shown, caretStart, length);
        }

        return null;
    }

    private static int? MatchTemplateLine(int renderedIndex, string renderedLine, int renderedCount,
        string[] templateLines)
    {
        var aligned = renderedIndex + (templateLines.Length - renderedCount);
        if (aligned >= 0 && aligned < templateLines.Length && Compatible(templateLines[aligned], renderedLine))
        {
            return aligned;
        }

        // Away from the alignment only an identical line counts, and only when it is the one such line.
        int? only = null;
        for (var i = 0; i < templateLines.Length; i++)
        {
            if (templateLines[i] != renderedLine)
            {
                continue;
            }

            if (only is not null)
            {
                return null;
            }

            only = i;
        }

        return only;
    }

    /// <summary>Equal, or the template line's text outside its <c>{{ }}</c> calls appears in the rendered line in
    /// order, starting where the rendered line starts. A blank template line matches only a blank rendered line.</summary>
    internal static bool Compatible(string templateLine, string renderedLine)
    {
        if (templateLine == renderedLine)
        {
            return true;
        }

        if (!templateLine.Contains("{{", StringComparison.Ordinal))
        {
            return false;
        }

        // The text before the first call anchors the line: a line that starts with a call (`  {{ var('c') }},`)
        // could match any rendered line with the same indentation and ending.
        var pieces = Expression().Split(templateLine);
        if (pieces[0].Trim().Length == 0)
        {
            return false;
        }

        if (!renderedLine.StartsWith(pieces[0], StringComparison.Ordinal))
        {
            return false;
        }

        var position = pieces[0].Length;
        for (var i = 1; i < pieces.Length; i++)
        {
            if (pieces[i].Length == 0)
            {
                continue;
            }

            var found = renderedLine.IndexOf(pieces[i], position, StringComparison.Ordinal);
            if (found < 0)
            {
                return false;
            }

            position = found + pieces[i].Length;
        }

        return pieces[^1].Length == 0 || renderedLine.EndsWith(pieces[^1], StringComparison.Ordinal);
    }

    /// <summary>Equal lines map column for column. Otherwise the template's literal text is found in the rendered line
    /// in order (as <see cref="Compatible"/> does): a caret on literal text maps to the same text in the template, a
    /// caret on what a call expanded to maps to that call.</summary>
    private static (int Start, int End) MapColumns(string templateLine, string renderedLine, int start, int end)
    {
        if (templateLine == renderedLine)
        {
            return (start, end);
        }

        var calls = Expression().Matches(templateLine);
        var templateAt = 0;
        var renderedAt = 0;
        for (var i = 0; i <= calls.Count; i++)
        {
            var literalEnd = i < calls.Count ? calls[i].Index : templateLine.Length;
            var literal = templateLine[templateAt..literalEnd];
            var found = i == 0 ? 0 : renderedLine.IndexOf(literal, renderedAt, StringComparison.Ordinal);
            if (i == calls.Count && literal.Length > 0)
            {
                found = renderedLine.EndsWith(literal, StringComparison.Ordinal) ? renderedLine.Length - literal.Length : -1;
            }

            if (found < 0)
            {
                break;
            }

            if (start < found && i > 0)
            {
                // The caret is on the expansion of the previous call.
                return (calls[i - 1].Index, calls[i - 1].Index + calls[i - 1].Length);
            }

            if (start < found + literal.Length)
            {
                var mappedEnd = Math.Min(end, found + literal.Length);
                return (templateAt + (start - found), templateAt + (mappedEnd - found));
            }

            renderedAt = found + literal.Length;
            if (i == calls.Count)
            {
                break;
            }

            templateAt = calls[i].Index + calls[i].Length;
        }

        // The whole line, without its indentation and trailing blanks.
        var first = templateLine.Length - templateLine.TrimStart().Length;
        var last = templateLine.TrimEnd().Length;
        return (first, Math.Max(first, last));
    }

    /// <summary>What the compiler does to pipeline text before running it: LF line ends, trailing blanks and one
    /// trailing <c>;</c> removed.</summary>
    private static string Normalize(string sql)
    {
        var normalized = sql.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n').TrimEnd();
        return normalized.EndsWith(';') ? normalized[..^1].TrimEnd() : normalized;
    }

    private static string[] SplitLines(string text) =>
        text.Replace("\r\n", "\n", StringComparison.Ordinal).Split('\n');

    [GeneratedRegex(@"^LINE (?<n>\d+): ")]
    private static partial Regex LineMarker();

    [GeneratedRegex(@"\{\{.*?\}\}")]
    private static partial Regex Expression();
}
