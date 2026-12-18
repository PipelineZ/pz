using System.Text.Json;
using Pz.Contracts;
using Pz.Core.Validation;
using Pz.Host;

namespace Pz.Mcp;

/// <summary>The one result shape every pz MCP tool returns, written by <see cref="Envelope"/> in Pz.Contracts.
/// This adapter maps <see cref="PzError"/> to the wire <see cref="Diagnostic"/> so tool handlers keep their
/// call sites. The shape is an append-only stability contract (https://pipelinez.dev/reference/mcp-contract/).</summary>
public static class ToolEnvelope
{
    public static string Ok(Action<Utf8JsonWriter>? writeResult = null, bool? applied = null) =>
        Envelope.Ok(writeResult, applied);

    /// <param name="writeResult">Writes a <c>result</c> object alongside the errors. An error envelope
    /// may still carry one: a mutation that applied and then failed self-verify has real facts to
    /// report about what it did, and those facts are often what explains the errors.</param>
    public static string Errors(
        IReadOnlyList<PzError> errors, bool? applied = null, Action<Utf8JsonWriter>? writeResult = null) =>
        Errors(DiagnosticMapper.From(errors), applied, writeResult);

    /// <summary>The same envelope from diagnostics the host already produced, fixes and ranges included.</summary>
    public static string Errors(
        IReadOnlyList<Diagnostic> errors, bool? applied = null, Action<Utf8JsonWriter>? writeResult = null) =>
        Envelope.Errors(errors, applied, writeResult);
}
