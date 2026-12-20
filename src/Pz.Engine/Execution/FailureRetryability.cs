using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>Whether running a failed node again with no change can succeed. A failure says so itself when it can
/// (a connector that marked its error transient, a DuckDB IO error the transient classifier recognises); otherwise
/// its class decides for the kinds that are about a remote or a deadline (<c>network</c>, <c>timeout</c>,
/// <c>breaker_open</c>, <c>connector_host</c>), and then the error code's catalog verdict: <c>yes</c> is true,
/// <c>no</c> is false, and <c>depends</c> (or a code the catalog lacks) is null, pz cannot tell.</summary>
public static class FailureRetryability
{
    /// <summary>True when <paramref name="ex"/>, or an exception it wraps, says a retry can help.</summary>
    public static bool SaysTransient(Exception ex)
    {
        for (var e = ex; e is not null; e = e.InnerException)
        {
            if (e is PzConnectorException { IsTransient: true })
            {
                return true;
            }

            if (e is DuckDB.NET.Data.DuckDBException && DuckTransientErrors.IsTransient(e.Message))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The verdict from the code and the failure class alone.</summary>
    public static bool? For(string code, string? failureClass)
    {
        var kind = failureClass is null ? null : failureClass.Split(':', 2)[0];
        if (kind is FailureClass.Network or FailureClass.Timeout or FailureClass.BreakerOpen or FailureClass.ConnectorHost)
        {
            return true;
        }

        return PzErrorCatalog.Find(code)?.Retryable switch
        {
            "yes" => true,
            "no" => false,
            _ => null,
        };
    }

    /// <summary>The project-relative file a failure of <paramref name="node"/> points at when its error names none:
    /// the pipeline's own file, or connections.yml for a read or a write. A check has no file of its own here.</summary>
    public static string? FileOf(DagNode node) => node.Definition switch
    {
        Pz.Core.Model.PipelineDef pipeline => pipeline.FilePath,
        SourceDatasetDef source => source.Source.FilePath,
        SinkOutputDef sink => sink.Sink.FilePath,
        _ => null,
    };
}
