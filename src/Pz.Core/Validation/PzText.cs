namespace Pz.Core.Validation;

/// <summary>The line table of one text: converts between character offsets and the 1-based line/column
/// positions a <see cref="PzSpan"/> uses (columns in UTF-16 code units, the same as .NET string indexes).
/// A line ends at "\n" (so also at "\r\n"); a lone "\r" is not a line end.</summary>
public sealed class PzText
{
    private readonly List<int> _lineStarts = [0];

    public PzText(string text)
    {
        Text = text;
        for (var i = 0; i < text.Length; i++)
        {
            if (text[i] == '\n')
            {
                _lineStarts.Add(i + 1);
            }
        }
    }

    public string Text { get; }

    public PzPosition PositionOf(int offset)
    {
        var index = _lineStarts.BinarySearch(offset);
        if (index < 0)
        {
            index = ~index - 1;
        }

        return new PzPosition(index + 1, offset - _lineStarts[index] + 1);
    }

    public PzSpan SpanOf(int start, int end) => new(PositionOf(start), PositionOf(end));

    /// <summary>The offset of <paramref name="position"/>, or -1 when it lies outside the text.</summary>
    public int OffsetOf(PzPosition position)
    {
        if (position.Line < 1 || position.Line > _lineStarts.Count || position.Col < 1)
        {
            return -1;
        }

        var offset = _lineStarts[position.Line - 1] + position.Col - 1;
        var lineEnd = position.Line < _lineStarts.Count ? _lineStarts[position.Line] : Text.Length + 1;
        return offset < lineEnd ? offset : -1;
    }

    /// <summary>The text a span covers, or null when either end lies outside the text or the span is reversed.</summary>
    public string? Slice(PzSpan span)
    {
        var start = OffsetOf(span.Start);
        var end = OffsetOf(span.End);
        return start < 0 || end < start || end > Text.Length ? null : Text[start..end];
    }

    /// <summary>Applies <paramref name="edits"/> (all with a range) bottom-up. Returns null when two of them
    /// overlap or one lies outside the text, so a fix is applied whole or not at all.</summary>
    public static string? Apply(string text, IEnumerable<PzEdit> edits)
    {
        var table = new PzText(text);
        var resolved = new List<(int Start, int End, string NewText)>();
        foreach (var edit in edits)
        {
            if (edit.Range is not { } range)
            {
                return null;
            }

            int start = table.OffsetOf(range.Start), end = table.OffsetOf(range.End);
            if (start < 0 || end < start || end > text.Length)
            {
                return null;
            }

            resolved.Add((start, end, edit.NewText));
        }

        resolved.Sort((a, b) => a.Start != b.Start ? a.Start.CompareTo(b.Start) : a.End.CompareTo(b.End));
        for (var i = 1; i < resolved.Count; i++)
        {
            if (resolved[i].Start < resolved[i - 1].End)
            {
                return null;
            }
        }

        var result = text;
        for (var i = resolved.Count - 1; i >= 0; i--)
        {
            var (start, end, newText) = resolved[i];
            result = string.Concat(result.AsSpan(0, start), newText, result.AsSpan(end));
        }

        return result;
    }
}
