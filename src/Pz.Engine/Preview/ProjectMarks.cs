using Pz.Core.Dag;
using Pz.Core.Model;

namespace Pz.Engine.Preview;

/// <summary>The one mark set every reader of row values uses: every column name marked <c>redact: true</c> and every
/// one marked <c>pii: true</c> anywhere in the project (any DAG node, any pipeline including ephemeral ones, which have
/// no node, any entity or read). Masking keys on the name across the whole project, since a marked column can pass
/// through a pipeline that does not mark it again. The two sets are kept apart: a human is shown pii, an AI actor is
/// not. Names compare ignoring case.</summary>
public sealed record ProjectMarks(IReadOnlyList<string> Redacted, IReadOnlyList<string> Pii)
{
    public static ProjectMarks None { get; } = new([], []);

    /// <summary>The columns <paramref name="actor"/> must not see: every redacted one, and for an AI actor every pii one.</summary>
    public IReadOnlyList<string> For(ActorKind actor) => actor == ActorKind.Ai ? All : Redacted;

    /// <summary>Redacted and pii together: what an AI actor must not see, and what a run records as marked.</summary>
    public IReadOnlyList<string> All => [.. Redacted.Concat(Pii).Distinct(StringComparer.OrdinalIgnoreCase).Order(StringComparer.Ordinal)];

    /// <summary>The marks of <paramref name="project"/> as compiled into <paramref name="dag"/>.</summary>
    public static ProjectMarks Of(PzProject project, CompiledDag dag)
    {
        ArgumentNullException.ThrowIfNull(project);
        ArgumentNullException.ThrowIfNull(dag);
        var redacted = new List<string>();
        var pii = new List<string>();
        foreach (var node in dag.Nodes)
        {
            switch (node.Definition)
            {
                case SourceDatasetDef source:
                    redacted.AddRange(source.Dataset.RedactedColumns);
                    pii.AddRange(IntentRules.PiiColumns(source.Source, source.Dataset));
                    break;
                case PipelineDef pipeline:
                    redacted.AddRange(pipeline.RedactedColumns);
                    pii.AddRange(pipeline.ColumnIntents.Where(c => c.Pii).Select(c => c.Name));
                    break;
            }
        }

        foreach (var pipeline in project.Pipelines)
        {
            redacted.AddRange(pipeline.RedactedColumns);
            pii.AddRange(pipeline.ColumnIntents.Where(c => c.Pii).Select(c => c.Name));
        }

        foreach (var connection in project.Connections)
        {
            pii.AddRange(connection.EntityIntents.Values.SelectMany(e => e.Columns.Where(c => c.Pii).Select(c => c.Name)));
            foreach (var dataset in connection.Datasets)
            {
                redacted.AddRange(dataset.RedactedColumns);
                pii.AddRange(IntentRules.PiiColumns(connection, dataset));
            }
        }

        return new(Distinct(redacted), Distinct(pii));
    }

    private static List<string> Distinct(IEnumerable<string> names) =>
        [.. names.Distinct(StringComparer.OrdinalIgnoreCase).Order(StringComparer.Ordinal)];
}
