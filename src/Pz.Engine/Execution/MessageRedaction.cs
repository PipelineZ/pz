using Pz.Connectors.Abstractions;
using Pz.Core.Validation;
using Pz.DuckDb;

namespace Pz.Engine.Execution;

/// <summary>A thin, NAMED seam over <see cref="NativeStatementRedactor"/> so raw-message call sites
/// express intent ("redact this before it reaches a user/log/artifact") rather than reaching for a
/// helper whose name reads as SQL-specific. Delegates entirely to
/// <see cref="NativeStatementRedactor.SanitizeEngineMessage"/>:
/// drops a DuckDB parser/binder's verbatim "LINE n: ..." statement-echo block, then masks the
/// single-quoted literals remaining in the summary to <c>'***'</c>, except an object/file URL (userinfo
/// and query masked) and an extension's nested <c>Original error message: '...'</c> (URLs and
/// credential-named <c>key=value</c> pairs masked).
///
/// This is METADATA-level hardening, NOT a PII-proof guarantee: it strips the two shapes DuckDB/engine
/// exceptions are known to leak through (a verbatim statement echo, a single-quoted literal), and
/// nothing else. A message that embeds sensitive data outside those shapes -- inside a double-quoted
/// identifier, a connector-specific error format with no quoting at all, free text, a stack trace, etc.
/// -- passes through completely unchanged. Callers that need an actual data-loss-prevention guarantee
/// must not rely on this seam alone.</summary>
public static class MessageRedaction
{
    public static string Redact(string message) => NativeStatementRedactor.SanitizeEngineMessage(message);

    /// <summary>TRUST BOUNDARY: <see cref="IsTrusted"/> exceptions -- PipelineZ's own <see cref="PzConnectorException"/>,
    /// <see cref="PzConfigException"/>, <see cref="PzValidationException"/>, and
    /// <see cref="UnsupportedArrowTypeException"/> (only column names and type names)
    /// -- are developer-authored and ALREADY sanitized at their native sites before being wrapped (e.g.
    /// <see cref="NativeSetup.ExecuteSetupAsync"/> and <see cref="SourceLoadExecutor"/>'s native-scan
    /// catch both run <see cref="NativeStatementRedactor.SanitizeEngineMessage"/> on the raw engine text
    /// BEFORE embedding it in a <see cref="PzConnectorException"/> message -- the standing discipline). Their
    /// <c>Message</c> is passed through UNREDACTED so operator-facing identifiers (a column/table/dataset
    /// name quoted in a Pz-authored error) stay actionable instead of being masked to <c>'***'</c>
    /// alongside genuinely sensitive data.
    ///
    /// Every other exception -- a raw/foreign one (DuckDBException, NpgsqlException, IOException, or any
    /// arbitrary <see cref="Exception"/> that didn't pass through a Pz wrapper) -- may still echo raw
    /// SQL, a statement fragment, or other data verbatim, so its message is redacted via
    /// <see cref="Redact(string)"/>.
    ///
    /// The guarantee is the same METADATA-level hardening, not a PII-proof guarantee: a Pz exception that
    /// -- contrary to the discipline above -- embeds unsanitized raw engine/data text would pass through
    /// unredacted.</summary>
    public static string Redact(Exception ex) => IsTrusted(ex) ? ex.Message : Redact(ex.Message);

    /// <summary>The message a run failure's structured diagnostic carries. With <paramref name="keepLiterals"/> and a
    /// secret set that allows it, the foreign message keeps its literals and masks only the secrets
    /// (<see cref="NativeStatementRedactor.SanitizeForDiagnostic"/>); otherwise it is masked like the legacy message,
    /// every literal. Either way, and for a trusted message too, the run's secret values are masked on top. With no
    /// secrets known for the run, the same text as <see cref="Redact(Exception)"/>: fail closed.</summary>
    public static string ForDiagnostic(Exception ex, RunSecrets? secrets, bool keepLiterals)
    {
        if (secrets is null)
        {
            return Redact(ex);
        }

        if (IsTrusted(ex))
        {
            return NativeStatementRedactor.MaskSecrets(ex.Message, secrets);
        }

        return keepLiterals
            ? NativeStatementRedactor.SanitizeForDiagnostic(ex.Message, secrets)
            : NativeStatementRedactor.MaskSecrets(Redact(ex.Message), secrets);
    }

    private static bool IsTrusted(Exception ex) =>
        ex is PzConnectorException or PzConfigException or PzValidationException or UnsupportedArrowTypeException;
}
