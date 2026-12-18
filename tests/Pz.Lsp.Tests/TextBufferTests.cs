using Pz.Lsp;

namespace Pz.Lsp.Tests;

public sealed class TextBufferTests
{
    // The astral character takes two UTF-16 code units, the CJK character one: LSP columns count code units.
    private const string Mixed = "café \U0001F600 世界 = 1\r\nsecond\nthird\rfourth";

    [Fact]
    public void LinesEndAtLfCrLfAndLoneCr()
    {
        var b = new TextBuffer(Mixed);
        Assert.Equal(4, b.LineCount);
        Assert.Equal("café \U0001F600 世界 = 1", b.Line(0));
        Assert.Equal("second", b.Line(1));
        Assert.Equal("third", b.Line(2));
        Assert.Equal("fourth", b.Line(3));
    }

    [Fact]
    public void ColumnsCountUtf16CodeUnitsAndClampToTheLine()
    {
        var b = new TextBuffer(Mixed);
        // "café " is 5 units, the emoji 2, so the space after it is at 7 and "世" at 8.
        Assert.Equal('世', b.Text[b.OffsetAt(0, 8)]);
        Assert.Equal((0, 8), b.PositionAt(b.OffsetAt(0, 8)));
        Assert.Equal(b.OffsetAt(1, 0), b.OffsetAt(0, 9999) + 2); // past the end clamps before the CRLF
        Assert.Equal(b.Text.Length, b.OffsetAt(99, 0));
        Assert.Equal((3, 6), b.PositionAt(b.Text.Length));
    }

    [Fact]
    public void IncrementalChangesReplaceTheRangeAndReindex()
    {
        var b = new TextBuffer("one\ntwo\nthree");
        b.Replace(1, 1, 2, 2, "X\nY");
        Assert.Equal("one\ntX\nYree", b.Text);
        Assert.Equal(3, b.LineCount);
        b.Replace(null, 0, 0, 0, "all new");
        Assert.Equal("all new", b.Text);
    }

    [Fact]
    public void EditsApplyAgainstTheOriginalTextAndOverlapsAreRefused()
    {
        Assert.Equal("a1 b2", TextBuffer.ApplyEdits("ax bx", [(0, 1, 0, 2, "1"), (0, 4, 0, 5, "2")]));
        Assert.Null(TextBuffer.ApplyEdits("abcdef", [(0, 0, 0, 4, "x"), (0, 2, 0, 5, "y")]));
    }
}
