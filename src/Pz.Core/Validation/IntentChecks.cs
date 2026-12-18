using Pz.Core.Model;

namespace Pz.Core.Validation;

/// <summary>Checks of intent against a known set of columns, shared by the loader (an entity's declared contract)
/// and the dry compile (a pipeline's bound output).</summary>
public static class IntentChecks
{
    /// <summary>PZ0404 warnings, one per <paramref name="intents"/> entry that names none of
    /// <paramref name="known"/> (names fold case). The message names the nearest column and the fix renames the
    /// entry to it, when the entry has a position. <paramref name="file"/> is the file that wrote the entries and
    /// <paramref name="where"/> says whose they are ("pipeline 'orders'").</summary>
    public static IEnumerable<PzWarning> UnknownColumns(
        IEnumerable<ColumnIntent> intents, IReadOnlyCollection<string> known, string file, string where)
    {
        var names = known.ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (var intent in intents.Where(i => !names.Contains(i.Name)))
        {
            var nearest = Nearest(known, intent.Name);
            var what = intent.Pii ? "documents and marks pii: true on" : "documents";
            yield return new PzWarning(PzErrorCode.ColumnIntentUnknownColumn,
                $"{where}: columns: {what} '{intent.Name}', which is not a column there" +
                (nearest is null ? "" : $" -- did you mean '{nearest}'") +
                (intent.Pii ? ", so the pii mark protects nothing" : "") + ".",
                file, null,
                nearest is null ? "fix the name, or remove the entry" : $"rename the entry to '{nearest}'")
            {
                Range = intent.NameRange,
                Params = nearest is null
                    ? new Dictionary<string, string> { ["column"] = intent.Name }
                    : new Dictionary<string, string> { ["column"] = intent.Name, ["suggestion"] = nearest },
                Fixes = nearest is not null && intent.NameRange is { } range
                    ? [new PzFix($"Rename the entry to '{nearest}'", [new PzEdit(file, range, nearest)])]
                    : [],
            };
        }
    }

    /// <summary>The known name closest to <paramref name="name"/> by edit distance (a swap of two letters costs
    /// two), when it is within two edits and strictly closer than the name is long; ties go to the first.</summary>
    private static string? Nearest(IReadOnlyCollection<string> known, string name)
    {
        string? best = null;
        var bestDistance = int.MaxValue;
        foreach (var candidate in known)
        {
            var d = Distance(name.ToLowerInvariant(), candidate.ToLowerInvariant());
            if (d < bestDistance)
            {
                (best, bestDistance) = (candidate, d);
            }
        }

        return bestDistance <= 2 && bestDistance < name.Length ? best : null;
    }

    private static int Distance(string a, string b)
    {
        var row = Enumerable.Range(0, b.Length + 1).ToArray();
        for (var i = 1; i <= a.Length; i++)
        {
            var diagonal = row[0];
            row[0] = i;
            for (var j = 1; j <= b.Length; j++)
            {
                var above = row[j];
                row[j] = Math.Min(Math.Min(row[j] + 1, row[j - 1] + 1), diagonal + (a[i - 1] == b[j - 1] ? 0 : 1));
                diagonal = above;
            }
        }

        return row[b.Length];
    }
}
