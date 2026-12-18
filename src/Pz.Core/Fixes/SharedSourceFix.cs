using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;

namespace Pz.Core.Fixes;

/// <summary>The fix for a source read by more than one pipeline (PZ0349): read it once in a new
/// <c>pipelines/stg_&lt;source&gt;_&lt;dataset&gt;.sql</c> and have every reader <c>ref()</c> that. Offered only when it
/// is total: every call is a bare <c>source('s', 'd')</c> (options would have to move to the new file), the
/// staging name is a legal identifier and nothing already uses it.</summary>
public static class SharedSourceFix
{
    public static string StagingName(string source, string dataset) => $"stg_{source}_{dataset}".Replace('.', '_');

    public static IReadOnlyList<PzFix> Compute(string source, string dataset, IReadOnlyList<CallSite> calls,
        IReadOnlySet<string> existingPipelines)
    {
        var staged = StagingName(source, dataset);
        if (calls.Count == 0 || calls.Any(c => c.Kwargs.Count > 0) ||
            source.Contains('\'') || dataset.Contains('\'') ||
            PzIdentifier.Problem(staged) is not null || existingPipelines.Contains(staged))
        {
            return [];
        }

        var edits = calls.Select(c => new PzEdit(c.File, c.Call, $"ref('{staged}')")).ToList();
        edits.Add(new PzEdit($"pipelines/{staged}.sql", null, $"select * from {{{{ source('{source}', '{dataset}') }}}}\n"));
        return [new PzFix($"Read {source}.{dataset} once in pipelines/{staged}.sql and ref() it", edits)];
    }
}
