using Pz.Core.Validation;

namespace Pz.Core.Model;

/// <summary>What a person said about one column: free text and a <c>pii</c> mark. Intent is documentation for
/// people and agents; it never reaches a NodeId, a connector or a staged table.
/// <paramref name="Type"/> is a documented type, never a contract: a contract is declared under an entity's
/// <c>read: columns:</c>. <see cref="NameRange"/> locates the name where the file said it, for rename fixes.</summary>
public sealed record ColumnIntent(string Name, string? Type = null, string? Description = null, bool Pii = false)
{
    public PzSpan? NameRange { get; init; }

    /// <summary><c>event_time: true</c>: the column says when each row's event happened, so a sink that writes it
    /// reports the newest value as its data's "as of" (<c>dataAsOf</c> in run_results.json). At most one per list.
    /// Like the rest of intent, never part of a NodeId.</summary>
    public bool EventTime { get; init; }
}

/// <summary>What connections.yml says about one entity, whichever directions it declares (or none).</summary>
public sealed record EntityIntent(string? Description, string? Owner, IReadOnlyList<ColumnIntent> Columns)
{
    public static readonly EntityIntent Empty = new(null, null, []);

    public bool IsEmpty => Description is null && Owner is null && Columns.Count == 0;
}

/// <summary>project.yml's <c>docs:</c> block for <c>pz docs</c>: the catalog title and the project-relative
/// markdown file whose text opens the index.</summary>
public sealed record DocsConfig(string? Title, string? Intro);

/// <summary>The one rule set for intent text, shared by every loader.</summary>
public static class IntentRules
{
    public const int MaxDescriptionChars = 2000;

    /// <summary>The columns of <paramref name="lists"/> merged by name (case-insensitively): the first
    /// non-empty description and type win, and a pii mark in any entry stands.</summary>
    public static IReadOnlyList<ColumnIntent> Merge(params IEnumerable<ColumnIntent>[] lists)
    {
        var merged = new List<ColumnIntent>();
        foreach (var intent in lists.SelectMany(l => l))
        {
            var at = merged.FindIndex(m => string.Equals(m.Name, intent.Name, StringComparison.OrdinalIgnoreCase));
            if (at < 0)
            {
                merged.Add(intent);
                continue;
            }

            var first = merged[at];
            merged[at] = first with
            {
                Type = first.Type ?? intent.Type,
                Description = first.Description ?? intent.Description,
                Pii = first.Pii || intent.Pii,
                EventTime = first.EventTime || intent.EventTime,
            };
        }

        return merged;
    }

    /// <summary>The columns an entity's read side documents: the entries on the entity itself and those on its
    /// <c>read:</c> block or <c>source()</c> call, merged.</summary>
    public static IReadOnlyList<ColumnIntent> EntityColumns(ConnectionDef connection, DatasetDef dataset) =>
        Merge(
            connection.EntityIntents.TryGetValue(dataset.Name, out var entity) ? entity.Columns : [],
            dataset.ColumnIntents);

    /// <summary>Names the entity's read side marks <c>pii: true</c>.</summary>
    public static IReadOnlyList<string> PiiColumns(ConnectionDef connection, DatasetDef dataset) =>
        [.. EntityColumns(connection, dataset).Where(c => c.Pii).Select(c => c.Name)];
}
