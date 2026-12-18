using System.Text;

namespace Pz.Core.Fmt;

/// <summary>A unified diff of two texts (3 lines of context, LF endings, <c>--- a/file</c> and <c>+++ b/file</c>
/// headers), for what <c>pz fmt --check</c> and <c>--diff</c> print. Pure and deterministic; empty when the texts are equal.</summary>
public static class UnifiedDiff
{
    private const int Context = 3;

    public static string Make(string file, string before, string after)
    {
        if (string.Equals(before, after, StringComparison.Ordinal))
        {
            return "";
        }

        var a = Lines(before);
        var b = Lines(after);
        var ops = Script(a, b);
        var output = new StringBuilder();
        output.Append("--- a/").Append(file).Append('\n').Append("+++ b/").Append(file).Append('\n');

        var index = 0;
        while (index < ops.Count)
        {
            while (index < ops.Count && ops[index].Kind == ' ')
            {
                index++;
            }

            if (index >= ops.Count)
            {
                break;
            }

            var start = Math.Max(0, index - Context);
            var end = index;
            var lastChange = index;
            while (end < ops.Count && end - lastChange <= Context * 2)
            {
                if (ops[end].Kind != ' ')
                {
                    lastChange = end;
                }

                end++;
            }

            end = Math.Min(ops.Count, lastChange + Context + 1);
            int aStart = ops[start].A, bStart = ops[start].B, aCount = 0, bCount = 0;
            for (var i = start; i < end; i++)
            {
                aCount += ops[i].Kind != '+' ? 1 : 0;
                bCount += ops[i].Kind != '-' ? 1 : 0;
            }

            output.Append("@@ -").Append(Range(aStart, aCount)).Append(" +").Append(Range(bStart, bCount)).Append(" @@\n");
            for (var i = start; i < end; i++)
            {
                output.Append(ops[i].Kind).Append(ops[i].Text).Append('\n');
            }

            index = end;
        }

        return output.ToString();
    }

    private static string Range(int start, int count) => count == 0 ? $"{start},0" : count == 1 ? $"{start + 1}" : $"{start + 1},{count}";

    private static List<string> Lines(string text)
    {
        var lines = text.Split('\n').Select(l => l.TrimEnd('\r')).ToList();
        if (lines.Count > 0 && lines[^1].Length == 0)
        {
            lines.RemoveAt(lines.Count - 1);
        }

        return lines;
    }

    private readonly record struct Op(char Kind, string Text, int A, int B);

    private static List<Op> Script(List<string> a, List<string> b)
    {
        var prefix = 0;
        while (prefix < a.Count && prefix < b.Count && a[prefix] == b[prefix])
        {
            prefix++;
        }

        var suffix = 0;
        while (suffix < a.Count - prefix && suffix < b.Count - prefix && a[^(suffix + 1)] == b[^(suffix + 1)])
        {
            suffix++;
        }

        var ma = a.Count - prefix - suffix;
        var mb = b.Count - prefix - suffix;
        var lcs = new int[ma + 1, mb + 1];
        for (var i = ma - 1; i >= 0; i--)
        {
            for (var j = mb - 1; j >= 0; j--)
            {
                lcs[i, j] = a[prefix + i] == b[prefix + j] ? lcs[i + 1, j + 1] + 1 : Math.Max(lcs[i + 1, j], lcs[i, j + 1]);
            }
        }

        var ops = new List<Op>();
        for (var i = 0; i < prefix; i++)
        {
            ops.Add(new Op(' ', a[i], i, i));
        }

        int x = 0, y = 0;
        while (x < ma || y < mb)
        {
            if (x < ma && y < mb && a[prefix + x] == b[prefix + y])
            {
                ops.Add(new Op(' ', a[prefix + x], prefix + x, prefix + y));
                x++;
                y++;
            }
            else if (x < ma && (y >= mb || lcs[x + 1, y] >= lcs[x, y + 1]))
            {
                ops.Add(new Op('-', a[prefix + x], prefix + x, prefix + y));
                x++;
            }
            else
            {
                ops.Add(new Op('+', b[prefix + y], prefix + x, prefix + y));
                y++;
            }
        }

        for (var i = 0; i < suffix; i++)
        {
            ops.Add(new Op(' ', a[a.Count - suffix + i], a.Count - suffix + i, b.Count - suffix + i));
        }

        return ops;
    }
}
