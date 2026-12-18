using System.Text;

namespace Pz.Core.Validation;

public sealed record PzError(string Code, string Message, string? File, int? Line, string? Hint)
{
    private static readonly IReadOnlyDictionary<string, string> NoParams = new Dictionary<string, string>();

    /// <summary>Where the problem is, when the error site knows (in <see cref="File"/>).
    /// <see cref="ToString"/> never reads it: the console text carries only the file and line.</summary>
    public PzSpan? Range { get; init; }

    public string? NodeId { get; init; }

    public IReadOnlyList<PzRelated> Related { get; init; } = [];

    /// <summary>The values the message was built from, never connection text or SQL.</summary>
    public IReadOnlyDictionary<string, string> Params { get; init; } = NoParams;

    public IReadOnlyList<PzFix> Fixes { get; init; } = [];

    public override string ToString()
    {
        var sb = new StringBuilder();
        sb.Append(Code).Append(": ").Append(Message);

        if (File is not null)
        {
            sb.Append(" (").Append(File);
            if (Line is not null)
            {
                sb.Append(':').Append(Line);
            }

            sb.Append(')');
        }

        if (Hint is not null)
        {
            sb.Append(" — hint: ").Append(Hint);
        }

        return sb.ToString();
    }
}
