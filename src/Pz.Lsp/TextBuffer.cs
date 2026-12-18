using System.Text;

namespace Pz.Lsp;

/// <summary>A document's text with the position arithmetic LSP needs. LSP positions are 0-based line and
/// 0-based UTF-16 code-unit character, which is exactly a .NET string index into the line, so no
/// re-encoding is needed; Pz.Contracts ranges are 1-based in both and convert by subtracting one. Lines end at
/// LF, CRLF or a lone CR; a character past the end of a line clamps to the line end, as the protocol asks.</summary>
public sealed class TextBuffer
{
    private List<int> _starts = [0];

    public TextBuffer(string text)
    {
        Text = text;
        Index();
    }

    public string Text { get; private set; }

    public int LineCount => _starts.Count;

    /// <summary>The line's text without its terminator; empty for a line past the end.</summary>
    public string Line(int line)
    {
        if (line < 0 || line >= _starts.Count)
        {
            return "";
        }

        var start = _starts[line];
        var end = line + 1 < _starts.Count ? _starts[line + 1] : Text.Length;
        while (end > start && (Text[end - 1] == '\n' || Text[end - 1] == '\r'))
        {
            end--;
        }

        return Text[start..end];
    }

    /// <summary>The string index of an LSP position, clamped into the document.</summary>
    public int OffsetAt(int line, int character)
    {
        if (line < 0)
        {
            return 0;
        }

        if (line >= _starts.Count)
        {
            return Text.Length;
        }

        return _starts[line] + Math.Clamp(character, 0, Line(line).Length);
    }

    /// <summary>The LSP position of a string index.</summary>
    public (int Line, int Character) PositionAt(int offset)
    {
        offset = Math.Clamp(offset, 0, Text.Length);
        var i = _starts.BinarySearch(offset);
        var line = i >= 0 ? i : ~i - 1;
        return (line, offset - _starts[line]);
    }

    /// <summary>Applies one <c>textDocument/didChange</c> content change; a null start line replaces everything.</summary>
    public void Replace(int? startLine, int startChar, int endLine, int endChar, string newText)
    {
        if (startLine is null)
        {
            Text = newText;
        }
        else
        {
            var a = OffsetAt(startLine.Value, startChar);
            var b = Math.Max(a, OffsetAt(endLine, endChar));
            Text = string.Concat(Text.AsSpan(0, a), newText, Text.AsSpan(b));
        }

        Index();
    }

    private void Index()
    {
        _starts = [0];
        for (var i = 0; i < Text.Length; i++)
        {
            if (Text[i] == '\n' || (Text[i] == '\r' && (i + 1 >= Text.Length || Text[i + 1] != '\n')))
            {
                _starts.Add(i + 1);
            }
        }
    }

    /// <summary>Applies LSP text edits (each against the original text) and returns the result, or null when two
    /// overlap. Lets a test compare a code action's edit with what the fix applier writes.</summary>
    public static string? ApplyEdits(string text, IEnumerable<(int StartLine, int StartChar, int EndLine, int EndChar, string NewText)> edits)
    {
        var buffer = new TextBuffer(text);
        var spans = edits
            .Select(e => (A: buffer.OffsetAt(e.StartLine, e.StartChar), B: buffer.OffsetAt(e.EndLine, e.EndChar), e.NewText))
            .OrderBy(s => s.A).ThenBy(s => s.B).ToList();
        var sb = new StringBuilder();
        var at = 0;
        foreach (var (a, b, newText) in spans)
        {
            if (a < at)
            {
                return null;
            }

            sb.Append(text, at, a - at).Append(newText);
            at = b;
        }

        return sb.Append(text, at, text.Length - at).ToString();
    }
}
