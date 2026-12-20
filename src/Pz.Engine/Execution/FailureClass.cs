using System.Globalization;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Pz.Connectors.Abstractions;
using Pz.Core.Dag;
using Pz.Core.Validation;

namespace Pz.Engine.Execution;

/// <summary>A failed node's stable failure class and fingerprint, the two fields that let a consumer group
/// failures without parsing message text. The class is <c>&lt;kind&gt;</c> or <c>&lt;kind&gt;:&lt;detail&gt;</c> from a
/// closed vocabulary; the detail is a fixed token (a connector's declared code, DuckDB's own error type),
/// never message text, so it carries no data and no secrets. The fingerprint hashes the error code, the
/// class, the node kind and the connector type, deliberately not the node name, node id or project, so the
/// same failure groups across projects and a consumer adds the node itself.</summary>
public static class FailureClass
{
    public const string Config = "config";
    public const string Connector = "connector";
    public const string ConnectorHost = "connector_host";
    public const string DuckDb = "duckdb";
    public const string Io = "io";
    public const string Network = "network";
    public const string Timeout = "timeout";
    public const string Cancelled = "cancelled";
    public const string Check = "check";
    public const string BreakerOpen = "breaker_open";
    public const string Engine = "engine";

    // Pz.Engine cannot reference Pz.PackageManagement, so the host's exception is recognised by its full type name.
    // A rename would silently reclassify host failures as `engine`; Pz.Cli.Tests' FailureClassHostTests pins it.
    private const string ConnectorHostTypeName = "Pz.PackageManagement.Hosting.ConnectorHostException";
    private const int MaxDetailLength = 48;

    /// <summary>DuckDB's own error-type prefix (<c>Binder Error: ...</c>) mapped to its lower_snake token. Closed:
    /// an unlisted prefix yields the bare <c>duckdb</c> class rather than echoing text from the message.</summary>
    private static readonly Dictionary<string, string> DuckDbTypes = new(StringComparer.Ordinal)
    {
        ["Binder"] = "binder",
        ["Catalog"] = "catalog",
        ["Conversion"] = "conversion",
        ["Constraint"] = "constraint",
        ["Parser"] = "parser",
        ["Syntax"] = "syntax",
        ["Invalid Input"] = "invalid_input",
        ["Invalid Type"] = "invalid_type",
        ["Mismatch Type"] = "mismatch_type",
        ["Out of Range"] = "out_of_range",
        ["Out of Memory"] = "out_of_memory",
        ["IO"] = "io",
        ["HTTP"] = "http",
        ["Connection"] = "connection",
        ["Permission"] = "permission",
        ["Not implemented"] = "not_implemented",
        ["Dependency"] = "dependency",
        ["Transaction"] = "transaction",
        ["Serialization"] = "serialization",
        ["Sequence"] = "sequence",
        ["Interrupt"] = "interrupt",
        ["Internal"] = "internal",
        ["Fatal"] = "fatal",
        ["Settings"] = "settings",
        ["Optimizer"] = "optimizer",
        ["Divide by Zero"] = "divide_by_zero",
        ["Unknown Type"] = "unknown_type",
    };

    /// <summary>The class of the exception that ended a node. Walks the inner exceptions (outermost first)
    /// and classifies by the first recognised type, so a wrapper does not hide its cause.</summary>
    public static string Classify(Exception ex)
    {
        ArgumentNullException.ThrowIfNull(ex);
        return ClassifyOrNull(ex, 0) ?? Engine;
    }

    private static string? ClassifyOrNull(Exception ex, int depth)
    {
        if (depth > 16)
        {
            return null;
        }

        if (Recognize(ex) is { } own)
        {
            return own;
        }

        if (ex is AggregateException aggregate)
        {
            foreach (var child in aggregate.InnerExceptions)
            {
                if (ClassifyOrNull(child, depth + 1) is { } fromChild)
                {
                    return fromChild;
                }
            }

            return null;
        }

        return ex.InnerException is { } inner ? ClassifyOrNull(inner, depth + 1) : null;
    }

    private static string? Recognize(Exception ex) => ex switch
    {
        PzConnectorException connector => Connector + ":" + ConnectorDetail(connector.Code),
        PzConfigException or PzValidationException => Config,
        DuckDBException duck => DuckDbClass(duck),
        _ when ex.GetType().FullName == ConnectorHostTypeName => ConnectorHost,
        TimeoutException => Timeout,
        // An HttpClient timeout surfaces as a cancellation wrapping a TimeoutException.
        OperationCanceledException { InnerException: TimeoutException } => Timeout,
        OperationCanceledException => Cancelled,
        HttpRequestException or SocketException => Network,
        IOException or UnauthorizedAccessException => Io,
        _ => null,
    };

    private static string ConnectorDetail(string? code)
    {
        if (string.IsNullOrWhiteSpace(code))
        {
            return "unspecified";
        }

        var builder = new StringBuilder(Math.Min(code.Length, MaxDetailLength));
        foreach (var c in code.Trim())
        {
            if (builder.Length == MaxDetailLength)
            {
                break;
            }

            builder.Append(c is >= 'A' and <= 'Z' ? char.ToLowerInvariant(c)
                : c is (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_' or '-' or '.' ? c
                : '_');
        }

        return builder.ToString();
    }

    /// <summary>DuckDB.NET's own <c>ErrorType</c> when the driver set one, else the prefix of the engine message
    /// (<c>Binder Error: ...</c>); either way a lower_snake token from a closed set, never message text.</summary>
    private static string DuckDbClass(DuckDBException ex)
    {
        var type = ex.ErrorType.ToString();
        if (type.Length > 0 && char.IsUpper(type[0]) && type != nameof(DuckDBErrorType.Invalid))
        {
            return DuckDb + ":" + SnakeCase(type);
        }

        var message = ex.Message;
        var end = message.IndexOf(" Error", StringComparison.Ordinal);
        return end > 0 && DuckDbTypes.TryGetValue(message[..end], out var token) ? DuckDb + ":" + token : DuckDb;
    }

    private static string SnakeCase(string pascal)
    {
        var builder = new StringBuilder(pascal.Length + 4);
        for (var i = 0; i < pascal.Length; i++)
        {
            var c = pascal[i];
            if (char.IsUpper(c) && i > 0 && !char.IsUpper(pascal[i - 1]))
            {
                builder.Append('_');
            }

            builder.Append(char.ToLowerInvariant(c));
        }

        return builder.ToString();
    }

    /// <summary>The class of a failure that has no exception, from the node and its error code: the
    /// node timeout (PZ0525, PZ0526), the open breaker (PZ0506), a failed check, else <c>engine</c>.</summary>
    public static string ForError(DagNode node, PzError error) => error.Code switch
    {
        PzErrorCode.NodeTimedOut or PzErrorCode.NodeUnresponsive => Timeout,
        PzErrorCode.BreakerOpen => BreakerOpen,
        _ when node.Kind == NodeKind.Check => Check,
        _ => Engine,
    };

    /// <summary><c>fp1:</c> plus the first 16 lowercase hex characters of
    /// SHA-256(<c>v1|code|class|node kind|connector type or "-"</c>).</summary>
    public static string Fingerprint(string code, string failureClass, NodeKind kind, string? connectorType) =>
        Pz.Contracts.Fingerprint.ForFailure(code, failureClass, kind.ToString(), connectorType);

    /// <summary>The connector type from the DAG definition, null for a node with no connector.</summary>
    public static string? ConnectorTypeOf(DagNode node) => node.Definition switch
    {
        SourceDatasetDef def => def.Source.Connector,
        SinkOutputDef def => def.Sink.Connector,
        _ => null,
    };

    /// <summary>Stamps a failed result with its class and fingerprint (a class already set by the exception
    /// path is kept); any other result is returned unchanged.</summary>
    public static NodeResult Stamp(DagNode node, NodeResult result)
    {
        if (result.Status != NodeStatus.Failed || result.Error is not { } error)
        {
            return result;
        }

        var failureClass = result.ErrorClass ?? ForError(node, error);
        // The structured diagnostic is completed here, where the class is known: the file a failure with no file of
        // its own points at, and the retry verdict when the failure itself said nothing.
        var diagnostic = result.Diagnostic ?? new NodeDiagnostic(error.Message, error.Hint, error.File, error.Line, error.Range);
        diagnostic = diagnostic with
        {
            File = diagnostic.File ?? FailureRetryability.FileOf(node),
            Retryable = diagnostic.Retryable ?? FailureRetryability.For(error.Code, failureClass),
        };
        return result with
        {
            ErrorClass = failureClass,
            ErrorFingerprint = Fingerprint(error.Code, failureClass, node.Kind, ConnectorTypeOf(node)),
            Diagnostic = diagnostic,
        };
    }
}
