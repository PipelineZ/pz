using System.Globalization;
using Pz.Core.Validation;

namespace Pz.Core.Fixes;

/// <summary>Text helpers the fix-its share: line geometry over a file's text, the block of lines a YAML key
/// owns, and rendering a YAML value as a one-line Scriban literal. All pure.</summary>
internal static class LineText
{
    public static string Eol(string text) => text.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";

    public static int LineStart(string text, int offset)
    {
        var i = text.LastIndexOf('\n', Math.Max(0, offset - 1));
        return offset == 0 || i < 0 ? 0 : i + 1;
    }

    /// <summary>The offset of the line's terminator (or the end of the text).</summary>
    public static int LineEnd(string text, int offset)
    {
        var i = text.IndexOf('\n', offset);
        if (i < 0)
        {
            return text.Length;
        }

        return i > 0 && text[i - 1] == '\r' ? i - 1 : i;
    }

    public static int NextLineStart(string text, int offset)
    {
        var i = text.IndexOf('\n', offset);
        return i < 0 ? text.Length : i + 1;
    }

    /// <summary>True when only spaces precede <paramref name="offset"/> on its line (the key opens a block-style entry).</summary>
    public static bool OpensLine(string text, int offset)
    {
        var start = LineStart(text, offset);
        return text.AsSpan(start, offset - start).Trim(' ').IsEmpty;
    }

    /// <summary>The whole lines a YAML key owns: from the start of its line through the last line indented
    /// deeper than the key (nested content, comments and blank lines in between included). Null when the key
    /// shares its line with something before it.</summary>
    public static PzSpan? KeyBlock(PzText table, PzSpan key)
    {
        var text = table.Text;
        var keyOffset = table.OffsetOf(key.Start);
        if (keyOffset < 0 || !OpensLine(text, keyOffset))
        {
            return null;
        }

        var start = LineStart(text, keyOffset);
        var indent = keyOffset - start;
        var end = NextLineStart(text, keyOffset);
        var cursor = end;
        while (cursor < text.Length)
        {
            var lineEnd = LineEnd(text, cursor);
            var line = text.AsSpan(cursor, lineEnd - cursor);
            var trimmed = line.TrimStart(' ');
            if (!trimmed.IsEmpty && line.Length - trimmed.Length <= indent)
            {
                break;
            }

            cursor = NextLineStart(text, cursor);
            if (!trimmed.IsEmpty)
            {
                end = cursor;
            }
        }

        return table.SpanOf(start, end);
    }

    /// <summary>The value as a one-line Scriban literal, or null when it has no safe one (an odd string, a key that
    /// is not an identifier, a null).</summary>
    public static string? ScribanLiteral(object? value)
    {
        switch (value)
        {
            case bool b:
                return b ? "true" : "false";
            case long or int:
                return Convert.ToString(value, CultureInfo.InvariantCulture);
            case double d:
                return d.ToString("R", CultureInfo.InvariantCulture);
            case string s:
                return s.Any(c => c is '\'' or '\\' or '\n' or '\r' or '{' or '}' or '#' || char.IsControl(c))
                    ? null
                    : $"'{s}'";
            case IReadOnlyList<object?> list:
                var items = new List<string>();
                foreach (var item in list)
                {
                    if (ScribanLiteral(item) is not { } rendered)
                    {
                        return null;
                    }

                    items.Add(rendered);
                }

                return "[" + string.Join(", ", items) + "]";
            case IReadOnlyDictionary<string, object?> map:
                var pairs = new List<string>();
                foreach (var (key, item) in map)
                {
                    if (!IsIdentifier(key) || ScribanLiteral(item) is not { } rendered)
                    {
                        return null;
                    }

                    pairs.Add($"{key}: {rendered}");
                }

                return pairs.Count == 0 ? "{}" : "{ " + string.Join(", ", pairs) + " }";
            default:
                return null;
        }
    }

    private static bool IsIdentifier(string key) =>
        key.Length > 0 && (char.IsAsciiLetter(key[0]) || key[0] == '_') &&
        key.All(c => char.IsAsciiLetterOrDigit(c) || c == '_');

    public static bool After(PzPosition a, PzPosition b) => a.Line > b.Line || (a.Line == b.Line && a.Col >= b.Col);
}
