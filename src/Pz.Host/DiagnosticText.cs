using System.Text;
using Pz.Contracts;

namespace Pz.Host;

/// <summary>The console text of a <see cref="Diagnostic"/>: <c>CODE: message (file:line) — hint: ...</c>, the
/// same bytes <c>PzError.ToString</c> has always printed. Ranges, fixes and the other v2 members are not part of
/// it; a front end that wants the fixes prints them itself.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class DiagnosticText
{
    public static string Format(Diagnostic d)
    {
        var sb = new StringBuilder();
        sb.Append(d.Code).Append(": ").Append(d.Message);
        if (d.File is not null)
        {
            sb.Append(" (").Append(d.File);
            if (d.Line is not null)
            {
                sb.Append(':').Append(d.Line);
            }

            sb.Append(')');
        }

        if (d.Hint is not null)
        {
            sb.Append(" — hint: ").Append(d.Hint);
        }

        return sb.ToString();
    }
}
