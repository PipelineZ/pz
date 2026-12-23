using System.Text;
using YamlDotNet.Core;
using YamlDotNet.Core.Events;
using YamlDotNet.RepresentationModel;

namespace Pz.Core.Fmt;

/// <summary>One YAML file's text with the line geometry the formatter edits by: the file is cut into whole lines
/// (each keeps its own terminator), and a mapping entry owns the lines from its key through its last content line.
/// Nothing here re-emits YAML, so comments, quoting and blank lines survive by construction.</summary>
internal sealed class YamlText
{
    private readonly int[] _lineStarts;

    private YamlText(string text, YamlMappingNode root)
    {
        Text = text;
        Root = root;
        var starts = new List<int> { 0 };
        for (var i = 0; i < text.Length; i++)
        {
            if (text[i] == '\n')
            {
                starts.Add(i + 1);
            }
        }

        if (starts[^1] == text.Length && starts.Count > 1)
        {
            starts.RemoveAt(starts.Count - 1);
        }

        _lineStarts = [.. starts];
        Eol = text.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";
    }

    public string Text { get; }

    public YamlMappingNode Root { get; }

    /// <summary>The line terminator this file uses, for text added to it.</summary>
    public string Eol { get; }

    public int LineCount => _lineStarts.Length;

    /// <summary>Null when the text is not one YAML document whose root is a mapping, or holds a bare carriage return.</summary>
    public static YamlText? TryParse(string text)
    {
        for (var i = 0; i < text.Length; i++)
        {
            if (text[i] == '\r' && (i + 1 >= text.Length || text[i + 1] != '\n'))
            {
                return null;
            }
        }

        if (Loading.YamlDepth.FirstTooDeep(text) is not null)
        {
            return null;
        }

        var stream = new YamlStream();
        try
        {
            stream.Load(new StringReader(text));
        }
        catch (Exception ex) when (ex is YamlException or InvalidOperationException or ArgumentException)
        {
            return null;
        }

        return stream.Documents.Count == 1 && stream.Documents[0].RootNode is YamlMappingNode root
            ? new YamlText(text, root)
            : null;
    }

    public int LineOffset(int line) => line < _lineStarts.Length ? _lineStarts[line] : Text.Length;

    /// <summary>The line without its terminator.</summary>
    public string Line(int line)
    {
        var start = _lineStarts[line];
        var end = line + 1 < _lineStarts.Length ? _lineStarts[line + 1] : Text.Length;
        while (end > start && Text[end - 1] is '\n' or '\r')
        {
            end--;
        }

        return Text[start..end];
    }

    public string Terminator(int line)
    {
        var start = _lineStarts[line];
        var end = line + 1 < _lineStarts.Length ? _lineStarts[line + 1] : Text.Length;
        var stop = end;
        while (stop > start && Text[stop - 1] is '\n' or '\r')
        {
            stop--;
        }

        return Text[stop..end];
    }

    /// <summary>The mapping's entries as (key, value) with scalar keys, or null when some key is not a scalar.</summary>
    public static List<(YamlScalarNode Key, YamlNode Value)>? Entries(YamlMappingNode map)
    {
        var entries = new List<(YamlScalarNode, YamlNode)>();
        foreach (var (key, value) in map.Children)
        {
            if (key is not YamlScalarNode scalar)
            {
                return null;
            }

            entries.Add((scalar, value));
        }

        return entries;
    }

    /// <summary>The 0-based line a node starts on.</summary>
    public static int LineOf(YamlNode node) => (int)node.Start.Line - 1;

    public static int ColumnOf(YamlNode node) => (int)node.Start.Column - 1;

    /// <summary>Why the entries of <paramref name="map"/> cannot be moved as whole lines, or null when they can: not a block
    /// mapping, an anchor or alias in it, a merge key, or a key that does not open its line.</summary>
    public string? WholeLineProblem(YamlMappingNode map)
    {
        if (map.Style != MappingStyle.Block)
        {
            return "it is written in flow style";
        }

        if (Entries(map) is not { } entries)
        {
            return "it has a key that is not a plain name";
        }

        var previous = -1;
        foreach (var (key, value) in entries)
        {
            if (!key.Anchor.IsEmpty || !value.Anchor.IsEmpty)
            {
                return "it uses an anchor or alias";
            }

            if (key.Value == "<<")
            {
                return "it uses a merge key";
            }

            var line = LineOf(key);
            if (line <= previous || line >= LineCount || ColumnOf(key) != ColumnOf(entries[0].Key) ||
                Line(line).AsSpan(0, ColumnOf(key)).Trim(' ').Length != 0)
            {
                return "its keys do not each open their own line";
            }

            previous = line;
        }

        return null;
    }

    /// <summary>The last line the entry whose key is on <paramref name="startLine"/> owns, scanning no further than
    /// <paramref name="limit"/> (exclusive). Deeper-indented lines, a block sequence at the key's own indent and a comment
    /// that sits right under such a line belong to the entry; blank lines and comments at the key's indent are
    /// the gap in front of the next entry.</summary>
    public int LastContentLine(int startLine, int limit, int indent)
    {
        var end = startLine;
        var blankSeen = false;
        for (var line = startLine + 1; line < limit; line++)
        {
            var text = Line(line);
            var trimmed = text.TrimStart(' ');
            if (trimmed.Length == 0)
            {
                blankSeen = true;
                continue;
            }

            var lineIndent = text.Length - trimmed.Length;
            if (trimmed[0] == '#')
            {
                if (lineIndent > indent && !blankSeen)
                {
                    end = line;
                }

                continue;
            }

            if (lineIndent > indent || (lineIndent == indent && (trimmed.StartsWith("- ", StringComparison.Ordinal) || trimmed == "-")))
            {
                end = line;
                blankSeen = false;
                continue;
            }

            break;
        }

        return end;
    }

    public bool IsCommentLine(int line) => Line(line).TrimStart(' ').StartsWith('#');

    /// <summary>The last line of the last entry of <paramref name="map"/>.</summary>
    public int EndOfMapping(YamlMappingNode map)
    {
        var entries = Entries(map)!;
        var last = entries[^1].Key;
        return LastContentLine(LineOf(last), LineCount, ColumnOf(last));
    }

    /// <summary>The mapping with its entries in <paramref name="order"/> (keys by name), every entry carrying the lines it owns;
    /// null when <paramref name="map"/> cannot be moved as whole lines.</summary>
    public string? Reordered(YamlMappingNode map, IReadOnlyList<string> order, bool attachLeadingComments)
    {
        if (WholeLineProblem(map) is not null || Entries(map) is not { } entries)
        {
            return null;
        }

        var count = entries.Count;
        var indent = ColumnOf(entries[0].Key);
        var keyLines = entries.Select(e => LineOf(e.Key)).ToArray();
        var ends = new int[count];
        for (var i = 0; i < count; i++)
        {
            ends[i] = LastContentLine(keyLines[i], i + 1 < count ? keyLines[i + 1] : LineCount, indent);
        }

        var first = keyLines[0];
        while (attachLeadingComments && first > 0 && IsCommentLine(first - 1))
        {
            first--;
        }

        var chunks = new string[count];
        for (var i = 0; i < count; i++)
        {
            var from = i == 0 ? first : ends[i - 1] + 1;
            var chunk = Text[LineOffset(from)..LineOffset(ends[i] + 1)];
            chunks[i] = chunk.EndsWith('\n') ? chunk : chunk + Eol;
        }

        var lastLine = ends[^1];
        var noFinalTerminator = Terminator(lastLine).Length == 0;
        var byKey = entries.Select((e, i) => (Key: e.Key.Value ?? "", Index: i)).ToDictionary(x => x.Key, x => x.Index);
        var joined = new StringBuilder();
        foreach (var key in order)
        {
            joined.Append(chunks[byKey[key]]);
        }

        // The region began at a key or comment line, so no blank line leads it: one that came along with an entry
        // moved to the front is dropped.
        var leading = 0;
        while (true)
        {
            var newline = joined.ToString(leading, Math.Min(joined.Length - leading, 4096)).IndexOf('\n', StringComparison.Ordinal);
            if (newline < 0 || joined.ToString(leading, newline).Trim().Length != 0)
            {
                break;
            }

            leading += newline + 1;
        }

        joined.Remove(0, leading);
        if (noFinalTerminator)
        {
            joined.Length -= Eol.Length;
        }

        return string.Concat(Text.AsSpan(0, LineOffset(first)), joined.ToString(), Text.AsSpan(LineOffset(lastLine + 1)));
    }

    /// <summary>Inserts the given lines (without terminators) after line <paramref name="after"/>.</summary>
    public string InsertAfterLine(int after, IReadOnlyList<string> lines)
    {
        var at = LineOffset(after + 1);
        var block = new StringBuilder();
        if (at >= Text.Length && !Text.EndsWith('\n'))
        {
            block.Append(Eol);
            block.Append(string.Join(Eol, lines));
        }
        else
        {
            foreach (var line in lines)
            {
                block.Append(line).Append(Eol);
            }
        }

        return string.Concat(Text.AsSpan(0, at), block.ToString(), Text.AsSpan(at));
    }

    /// <summary>Every mapping and scalar reduced to a comparable string: mappings with their keys sorted, so that two texts
    /// that differ only in the order of mapping keys are equal.</summary>
    public static string Canonical(YamlNode node, int depth = 0) => depth > 64 ? "?" : node switch
    {
        YamlMappingNode map => "{" + string.Join(",", map.Children
            .Select(kv => Canonical(kv.Key, depth + 1) + ":" + Canonical(kv.Value, depth + 1))
            .Order(StringComparer.Ordinal)) + "}",
        YamlSequenceNode seq => "[" + string.Join(",", seq.Children.Select(c => Canonical(c, depth + 1))) + "]",
        YamlScalarNode scalar => (scalar.Style is ScalarStyle.Plain or ScalarStyle.Any ? "p" : "q") +
            "'" + scalar.Value?.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("'", "\\'", StringComparison.Ordinal) + "'",
        _ => "?",
    };
}
