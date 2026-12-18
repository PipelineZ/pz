using Pz.Core.Model;
using Pz.Core.Validation;
using Scriban.Syntax;

namespace Pz.Core.Templating;

/// <summary>One named argument of a recorded call: <c>name: value</c>, each part with its range.</summary>
public sealed record CallKwarg(string Name, PzSpan NameRange, PzSpan ValueRange, PzSpan Range);

/// <summary>Where one <c>source()</c> or <c>sink()</c> call sits in its pipeline file. <see cref="Call"/> is the
/// whole <c>name(...)</c> text, <see cref="Args"/> what sits between the parentheses, and
/// <see cref="Positional"/> the ranges of the arguments that are not keywords. Ranges are file coordinates:
/// the template is parsed from the file's own text.</summary>
public sealed record CallSite(string Function, string Connection, string Entity, string File, PzSpan Call,
    PzSpan Args, IReadOnlyList<PzSpan> Positional, IReadOnlyList<CallKwarg> Kwargs)
{
    internal static CallSite? TryCreate(string function, string connection, string entity, PipelineDef pipeline,
        ScriptFunctionCall call)
    {
        var text = new PzText(pipeline.RawSql);
        if (!TryRange(text, call.Span, out var start, out var end) ||
            !pipeline.RawSql.AsSpan(start, end - start).StartsWith(function + "(", StringComparison.Ordinal) ||
            pipeline.RawSql[end - 1] != ')')
        {
            return null;
        }

        var positional = new List<PzSpan>();
        var kwargs = new List<CallKwarg>();
        foreach (var arg in call.Arguments)
        {
            if (arg is ScriptNamedArgument { Name: { } name, Value: { } value } named)
            {
                if (!TryRange(text, named.Span, out var whole0, out var whole1) ||
                    !TryRange(text, name.Span, out var name0, out var name1) ||
                    !TryRange(text, value.Span, out var value0, out var value1))
                {
                    return null;
                }

                kwargs.Add(new CallKwarg(name.Name, text.SpanOf(name0, name1), text.SpanOf(value0, value1),
                    text.SpanOf(whole0, whole1)));
            }
            else if (arg is not null && TryRange(text, arg.Span, out var a0, out var a1))
            {
                positional.Add(text.SpanOf(a0, a1));
            }
            else
            {
                return null;
            }
        }

        return new CallSite(function, connection, entity, pipeline.FilePath, text.SpanOf(start, end),
            text.SpanOf(start + function.Length + 1, end - 1), positional, kwargs);
    }

    /// <summary>Scriban's span end is the last character, inclusive; a range here is exclusive.</summary>
    private static bool TryRange(PzText text, Scriban.Parsing.SourceSpan span, out int start, out int end)
    {
        start = span.Start.Offset;
        end = span.End.Offset + 1;
        return start >= 0 && end > start && end <= text.Text.Length;
    }
}
