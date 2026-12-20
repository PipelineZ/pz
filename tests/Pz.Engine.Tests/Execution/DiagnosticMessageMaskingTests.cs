using Pz.Engine.Execution;

namespace Pz.Engine.Tests.Execution;

/// <summary>A run failure's diagnostic message masks the run's secrets and keeps every other literal; the legacy
/// message keeps masking every literal.</summary>
public sealed class DiagnosticMessageMaskingTests
{
    private const string Conversion =
        "Conversion Error: Could not convert string 'n/a' to INT32 when casting from source column amount\n\n" +
        "LINE 3:   CAST(amount AS INTEGER) AS amount\n" +
        "          ^";

    private static RunSecrets Secrets(params string[] values) => RunSecrets.Create(values, maskAllLiterals: false);

    [Fact]
    public void A_data_value_stays_and_the_line_echo_goes()
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic(Conversion, Secrets("hunter22"));

        Assert.Equal(
            "Conversion Error: Could not convert string 'n/a' to INT32 when casting from source column amount",
            message);
    }

    [Fact]
    public void The_legacy_rule_masks_the_same_value()
    {
        Assert.Contains("'***'", NativeStatementRedactor.SanitizeEngineMessage(Conversion));
    }

    [Fact]
    public void A_secret_value_is_masked_wherever_it_appears()
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic(
            "Binder Error: Referenced column \"s3cr3t-token\" not found; candidate 'xs3cr3t-tokeny'", Secrets("s3cr3t-token"));

        Assert.DoesNotContain("s3cr3t-token", message);
        Assert.Contains("\"***\"", message);
        Assert.Contains("'x***y'", message);
    }

    [Fact]
    public void A_short_secret_is_masked_only_as_a_whole_literal()
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic(
            "Conversion Error: Could not convert string 'abc' to INT32, abc", Secrets("abc"));

        Assert.Equal("Conversion Error: Could not convert string '***' to INT32, abc", message);
    }

    [Fact]
    public void The_longer_of_two_overlapping_secrets_is_masked_whole()
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic("value 'pass-word-long'", Secrets("pass", "pass-word-long"));

        Assert.Equal("value '***'", message);
    }

    [Theory]
    [InlineData("IO Error: failed 'Server=db;Password=Pa55w0rd!;'", "Pa55w0rd!")]
    [InlineData("HTTP Error: GET https://user:pw123@host/x?sig=abc123 failed", "pw123")]
    [InlineData("HTTP Error: GET https://host/x?sig=abc123 failed", "abc123")]
    [InlineData("HTTP Error: header Authorization: Bearer eyJhbGciOi rejected", "eyJhbGciOi")]
    public void Credentials_no_secret_list_names_are_masked_anyway(string raw, string credential)
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic(raw, Secrets());

        Assert.DoesNotContain(credential, message);
    }

    [Fact]
    public void Mask_all_keeps_the_legacy_rule()
    {
        var message = NativeStatementRedactor.SanitizeForDiagnostic(
            Conversion, RunSecrets.Create([], maskAllLiterals: true));

        Assert.Equal(NativeStatementRedactor.SanitizeEngineMessage(Conversion), message);
    }

    [Fact]
    public void Without_secrets_the_diagnostic_message_is_the_legacy_one()
    {
        var ex = new InvalidOperationException(Conversion);

        Assert.Equal(MessageRedaction.Redact(ex), MessageRedaction.ForDiagnostic(ex, secrets: null, keepLiterals: true));
    }

    [Fact]
    public void Empty_values_are_dropped_and_the_longest_comes_first()
    {
        var secrets = RunSecrets.Create(["ab", "", "abcd", "ab"], maskAllLiterals: false);

        Assert.Equal(["abcd", "ab"], secrets.Values);
    }
}
