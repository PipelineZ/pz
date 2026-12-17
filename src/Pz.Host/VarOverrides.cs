using System.Text.Json;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>Parses a front end's raw <c>--vars</c> JSON object into the override map
/// <c>ProjectLoader.Load</c> consumes. A non-object root and non-JSON text both surface as one
/// <see cref="PzValidationException"/> (PZ0102): the only exception type every caller already handles.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public static class VarOverrides
{
    public static Dictionary<string, object?>? Parse(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(json);
        }
        catch (JsonException ex)
        {
            throw VarsError($"--vars is not valid JSON: {ex.Message}");
        }

        using (document)
        {
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw VarsError($"--vars must be a JSON object, but was {DescribeKind(document.RootElement.ValueKind)}");
            }

            return (Dictionary<string, object?>)ToObject(document.RootElement)!;
        }
    }

    private static PzValidationException VarsError(string message) => new([new PzError(
        PzErrorCode.VarsInvalid,
        message,
        null,
        null,
        "--vars must be a JSON object, e.g. '{\"key\": 1}'")]);

    private static string DescribeKind(JsonValueKind kind) => kind switch
    {
        JsonValueKind.Array => "a JSON array",
        JsonValueKind.String => "a JSON string",
        JsonValueKind.Number => "a JSON number",
        JsonValueKind.True or JsonValueKind.False => "a JSON boolean",
        JsonValueKind.Null => "JSON null",
        _ => "not a JSON object",
    };

    private static object? ToObject(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Object => element.EnumerateObject().ToDictionary(p => p.Name, p => ToObject(p.Value)),
        JsonValueKind.Array => element.EnumerateArray().Select(ToObject).ToList(),
        JsonValueKind.String => element.GetString(),
        // The false branch casts to object deliberately: a conditional over a long branch and a double
        // branch widens to double, so every whole number would be boxed as double, not the long
        // ProjectLoader and every kwarg parser expect.
        JsonValueKind.Number => element.TryGetInt64(out var longValue) ? longValue : (object)element.GetDouble(),
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        _ => throw new ArgumentOutOfRangeException(nameof(element), element.ValueKind, "unsupported JSON value kind"),
    };
}
