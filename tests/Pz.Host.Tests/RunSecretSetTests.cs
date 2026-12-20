using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Engine.Execution;

namespace Pz.Host.Tests;

/// <summary>The run secret set fails closed: every configured string is masked, credentials anywhere.</summary>
public sealed class RunSecretSetTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-run-secret-set-tests", Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private RunSecrets Build(string connections, Dictionary<string, string>? env = null)
    {
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        File.WriteAllText(Path.Combine(_dir, "project.yml"),
            "name: secret_set_test\nversion: 0.1.0\nvars:\n  api_region: var-region-value\n");
        File.WriteAllText(Path.Combine(_dir, "connections.yml"), connections);
        var recorded = new RecordingEnvironment(env ?? []);
        var project = ProjectLoader.Load(_dir, recorded);
        return RunSecretSet.Build(recorded, project, new CompiledDag([]))!;
    }

    private const string Connections =
        "api:\n  connector: http\n  base_url: https://api.example.test\n  server: s3cr3t-host-token\n" +
        "  password: ${DB_PASS}\n  headers:\n    X-Auth: hdr-auth-value\n    X-Custom: hdr-custom-value\n" +
        "  dsn: \"Server=db;Pwd=dsn-pwd-value;\"\n  api_password: 12345678\n";

    private static string Mask(RunSecrets secrets, string text) => NativeStatementRedactor.SanitizeForDiagnostic(text, secrets);

    [Fact]
    public void Every_configured_string_and_every_env_value_is_masked()
    {
        var secrets = Build(Connections, new() { ["DB_PASS"] = "env-pass-value" });

        foreach (var value in new[] { "s3cr3t-host-token", "env-pass-value", "hdr-auth-value", "hdr-custom-value", "dsn-pwd-value", "var-region-value", "12345678" })
        {
            var masked = Mask(secrets, $"Binder Error: no column '{value}', near {value}.");
            Assert.DoesNotContain(value, masked);
        }
    }

    [Fact]
    public void Credentials_are_masked_inside_longer_text_and_header_credentials_count()
    {
        var secrets = Build(Connections, new() { ["DB_PASS"] = "env-pass-value" });

        Assert.Contains("env-pass-value", secrets.Values);
        Assert.Contains("hdr-auth-value", secrets.Values);
        Assert.Contains("dsn-pwd-value", secrets.Values);
        Assert.Contains("s3cr3t-host-token", secrets.ConfigValues);
        Assert.DoesNotContain("env-pass-value", Mask(secrets, "value xenv-pass-valuex"));
    }

    [Fact]
    public void A_configured_value_inside_a_longer_word_is_left_alone()
    {
        var secrets = Build("files:\n  connector: localfiles\n  root: in-data\n");

        Assert.Equal("column xin-datax, path ***/x.csv", Mask(secrets, "column xin-datax, path in-data/x.csv"));
    }

    [Fact]
    public void An_option_word_is_not_masked()
    {
        var secrets = Build("files:\n  connector: localfiles\n  root: data\n  format: csv\n");

        Assert.Equal("on_status[0] (skip), format csv, root data", Mask(secrets, "on_status[0] (skip), format csv, root data"));
    }

    [Fact]
    public void An_unrecorded_environment_gives_no_set()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: secret_set_test\nversion: 0.1.0\n");
        File.WriteAllText(Path.Combine(_dir, "connections.yml"), "files:\n  connector: localfiles\n  root: data\n");
        var env = new Dictionary<string, string>();

        Assert.Null(RunSecretSet.Build(env, ProjectLoader.Load(_dir, env), new CompiledDag([])));
    }
}
