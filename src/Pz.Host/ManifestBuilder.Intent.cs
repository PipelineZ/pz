using Pz.Contracts;
using Pz.Core.Loading;
using Pz.Core.Model;

namespace Pz.Host;

/// <summary>The author's intent (descriptions, owners, column notes, pii marks) laid onto the manifest. Every
/// member is written only when the project declared something, so a project without intent analyses to the same
/// bytes as before.</summary>
internal static partial class ManifestBuilder
{
    /// <summary>The columns of a node or entity with the intent merged in by name. A column the base lacks is not
    /// added when the base is a known schema (the entry documents nothing there; the warning says so); with no
    /// base the intent's own columns are the list, typed only if the author wrote a type.</summary>
    private static List<ManifestColumn>? WithIntent(IReadOnlyList<ManifestColumn>? known, IReadOnlyList<ColumnIntent> intents)
    {
        if (intents.Count == 0)
        {
            return known is null ? null : [.. known];
        }

        if (known is null || known.Count == 0)
        {
            return [.. intents.Select(i => new ManifestColumn
            {
                Name = i.Name,
                Type = i.Type ?? "",
                Description = i.Description,
                Pii = i.Pii ? true : null,
            })];
        }

        var byName = intents.ToDictionary(i => i.Name, StringComparer.OrdinalIgnoreCase);
        return [.. known.Select(c => byName.TryGetValue(c.Name, out var intent)
            ? c with { Description = intent.Description, Pii = intent.Pii ? true : null }
            : c)];
    }

    private static EntityIntent EntityIntentOf(ConnectionDef connection, string entity) =>
        connection.EntityIntents.TryGetValue(entity, out var intent) ? intent : EntityIntent.Empty;

    /// <summary>The entities of a connection: every read dataset, plus an entity that only a write or an
    /// <c>entities:</c> block with intent names.</summary>
    private static IEnumerable<ManifestEntity> Entities(ConnectionDef connection)
    {
        foreach (var dataset in connection.Datasets.OrderBy(d => d.Name, StringComparer.Ordinal))
        {
            var intent = EntityIntentOf(connection, dataset.Name);
            IReadOnlyList<ManifestColumn>? contract = dataset.Columns is null
                ? null
                : [.. dataset.Columns.Select(c => new ManifestColumn { Name = c.Key, Type = c.Value })];
            yield return new ManifestEntity
            {
                Name = dataset.Name,
                ColumnCount = dataset.Columns?.Count,
                Columns = WithIntent(contract, IntentRules.EntityColumns(connection, dataset)),
                Description = intent.Description,
                Owner = intent.Owner,
            };
        }

        var read = connection.Datasets.Select(d => d.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var (name, intent) in connection.EntityIntents.OrderBy(e => e.Key, StringComparer.Ordinal)
            .Where(e => !read.Contains(e.Key)))
        {
            yield return new ManifestEntity
            {
                Name = name,
                Columns = WithIntent(null, intent.Columns),
                Description = intent.Description,
                Owner = intent.Owner,
            };
        }
    }

    private static ManifestNode WithIntent(ManifestNode node, PipelineDef pipeline) => node with
    {
        Description = pipeline.Description,
        Owner = pipeline.Owner,
        OutputSchema = WithIntent(node.OutputSchema, pipeline.ColumnIntents),
    };

    private static ManifestNode WithIntent(ManifestNode node, ConnectionDef connection, string entity,
        DatasetDef? dataset)
    {
        var intent = EntityIntentOf(connection, entity);
        var columns = dataset is null ? intent.Columns : IntentRules.EntityColumns(connection, dataset);
        IReadOnlyList<ManifestColumn>? known = node.OutputSchema;
        if (known is null && dataset?.Columns is { } contract)
        {
            known = [.. contract.Select(c => new ManifestColumn { Name = c.Key, Type = c.Value })];
        }

        return node with
        {
            Description = intent.Description,
            Owner = intent.Owner,
            OutputSchema = columns.Count == 0 ? node.OutputSchema : WithIntent(known, columns),
        };
    }

    private static ManifestDocs? DocsOf(PzProject project) =>
        project.Docs is { } docs ? new ManifestDocs { Title = docs.Title, Intro = docs.Intro } : null;

    /// <summary>The project's vars for the manifest. A var read from the environment (any part of its declaration
    /// written with <c>${...}</c>) or with a credential-looking name keeps only its name and type, and is marked
    /// <see cref="ManifestVar.Withheld"/>; any other value goes through the same filter as connection options.</summary>
    private static IReadOnlyList<ManifestVar>? VarsOf(PzProject project) =>
        project.VarDecls.Count == 0 ? null : [.. project.VarDecls.Select(v => TypedVars.Shown(v, v.Name)
            ? new ManifestVar
            {
                Name = v.Name,
                Type = v.Type,
                Default = VarValue(v.Default),
                Description = v.Description,
                Options = v.Options.Count == 0 ? null : [.. v.Options.Select(VarValue)],
            }
            : new ManifestVar { Name = v.Name, Type = v.Type, Withheld = true })];
}
