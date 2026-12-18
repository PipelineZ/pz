using System.Text;
using Pz.Core.Validation;

namespace Pz.Core.Templating;

/// <summary>The fix for a <c>source()</c>/<c>sink()</c> call written across several lines: the same call with
/// every line break (and the indentation after it) collapsed to one space. A pure function of the file text. It
/// is offered only when the edit is total: a line break inside a quoted string, or a <c>#</c> comment inside
/// the call (which a collapse would swallow into the rest of the line), means no fix.</summary>
internal static class SplitCallFix
{
    internal static PzSpan CallRange(string sql, TemplateRenderer.SplitCall call) =>
        new PzText(sql).SpanOf(call.Start, call.Close + 1);

    internal static IReadOnlyList<PzFix> Fixes(string file, string sql, IReadOnlyList<TemplateRenderer.SplitCall> calls)
    {
        var text = new PzText(sql);
        var edits = new List<PzEdit>();
        foreach (var call in calls)
        {
            if (Collapse(sql.AsSpan(call.Open + 1, call.Close - call.Open - 1)) is not { } collapsed)
            {
                return [];
            }

            edits.Add(new PzEdit(file, text.SpanOf(call.Open + 1, call.Close), collapsed));
        }

        var name = calls.Select(c => c.Name).Distinct().Count() == 1 ? calls[0].Name : "source()/sink";
        return [new PzFix($"Put the {name}() call on one line", edits)];
    }

    /// <summary>The argument text on one line, or null when it holds a string with a line break or a comment.</summary>
    internal static string? Collapse(ReadOnlySpan<char> args)
    {
        var sb = new StringBuilder();
        var quote = '\0';
        for (var i = 0; i < args.Length; i++)
        {
            var c = args[i];
            if (quote != '\0')
            {
                if (c is '\n' or '\r')
                {
                    return null;
                }

                if (c == quote)
                {
                    quote = '\0';
                }

                sb.Append(c);
                continue;
            }

            if (c is '\'' or '"')
            {
                quote = c;
                sb.Append(c);
                continue;
            }

            if (c == '#')
            {
                return null;
            }

            if (!char.IsWhiteSpace(c))
            {
                sb.Append(c);
                continue;
            }

            var end = i;
            while (end < args.Length && char.IsWhiteSpace(args[end]))
            {
                end++;
            }

            var run = args[i..end];
            if (run.Contains('\n'))
            {
                if (i > 0 && end < args.Length)
                {
                    sb.Append(' ');
                }
            }
            else
            {
                sb.Append(run);
            }

            i = end - 1;
        }

        return sb.ToString();
    }
}
