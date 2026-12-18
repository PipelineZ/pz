using System.Text;
using Pz.Contracts;

namespace Pz.Host.Tests;

/// <summary>The credential-stripping cases px's dataset-location index carried before it read the manifest
/// instead: the same inputs, now asserted on the one implementation both consumers share.</summary>
public sealed class ManifestBuilderStripTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-host-tests", Guid.NewGuid().ToString("N"));

    public ManifestBuilderStripTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    private const string CrmSource = """
        crm:
          connector: localfiles
          root: "./data"
          entities:
            orders:
              read:
                path: orders.csv
                format: csv
        """;

    private Manifest AnalyzeSink(string sinkConnection)
    {
        File.WriteAllText(Path.Combine(_dir, "project.yml"), "name: locations\nversion: \"1.0\"\n");
        File.WriteAllText(Path.Combine(_dir, "connections.yml"), CrmSource + "\n" + sinkConnection + "\n");
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        File.WriteAllText(Path.Combine(_dir, "pipelines", "p.sql"),
            "INSERT INTO {{ sink('dest', 'orders_enriched', format: 'csv', strategy: 'replace') }}\n" +
            "select * from {{ source('crm', 'orders') }}\n");
        var result = new PzHost().Analyze(_dir, new AnalyzeOptions(Env: EnvPolicy.Permissive));
        Assert.True(result.Ok, string.Join("; ", result.Errors.Select(e => e.Message)));
        return result.Value!;
    }

    private static string Json(Manifest manifest) => Encoding.UTF8.GetString(ManifestJson.Write(manifest));

    [Theory]
    [InlineData("sqlserver", "connection_string: \"Server=sql1.contoso.net;Database=dw;User Id=px;Password=Hunter2!\"", "Hunter2")]
    [InlineData("sqlserver", "password: Hunter2!", "Hunter2")]
    [InlineData("azureblob", "endpoint: \"https://stprodlake.blob.core.windows.net/curated?sv=2024&sig=AbC%2Fsecret\"", "AbC")]
    [InlineData("azureblob", "connection_string: \"DefaultEndpointsProtocol=https;AccountName=stx;AccountKey=K3Y==\"", "K3Y")]
    [InlineData("quack", "uri: \"postgres://u:p4ss@db.local/app\"", "p4ss")]
    [InlineData("s3", "endpoint: \"https://bkt.s3.amazonaws.com/lake?X-Amz-Credential=AKIAXYZ%2F2026&X-Amz-Signature=deadbeef&X-Amz-Security-Token=sess123&X-Amz-Date=1\"", "deadbeef")]
    [InlineData("s3", "endpoint: \"https://api.example.com/v1/orders?access_token=tok-SECRET\"", "tok-SECRET")]
    [InlineData("sqlserver", "connection_string: \"Server=sql1.contoso.net;Database=dw;ApiKey=TopS3cretVal\"", "TopS3cretVal")]
    [InlineData("sqlserver", "connection_string: \"Server=sql1.contoso.net;Database=dw;Api Key=TopS3cretVal\"", "TopS3cretVal")]
    [InlineData("sqlserver", "connection_string: \"x://sql1.contoso.net;password=TopS3cretVal;Database=dw;ApiKey=OtherS3cret\"", "OtherS3cret")]
    [InlineData("mysql", "token: tok123", "tok123")]
    public void A_secret_in_a_sink_connection_never_reaches_the_manifest(string connector, string option, string secret)
    {
        var manifest = AnalyzeSink($"dest:\n  connector: {connector}\n  {option}\n");

        Assert.DoesNotContain(secret, Json(manifest), StringComparison.OrdinalIgnoreCase);
        Assert.Contains("dest", manifest.Connections!.Select(c => c.Name));
    }

    [Fact]
    public void Only_location_keys_of_an_unschemaed_connection_are_listed_and_a_variable_placeholder_is_kept()
    {
        var manifest = AnalyzeSink("dest:\n  connector: mysql\n  token: tok123\n  password: pw\n  database: \"${DB_NAME}\"\n");

        var dest = Assert.Single(manifest.Connections!, c => c.Name == "dest");
        Assert.Equal("pzvar_DB_NAME", dest.Settings["database"]);
        Assert.DoesNotContain("tok123", Json(manifest), StringComparison.Ordinal);
        Assert.DoesNotContain("\"pw\"", Json(manifest), StringComparison.Ordinal);
    }

    [Fact]
    public void A_relative_root_is_listed_as_written()
    {
        var manifest = AnalyzeSink("dest:\n  connector: localfiles\n  root: \"./data\"\n");

        Assert.Equal("./data", Assert.Single(manifest.Connections!, c => c.Name == "dest").Settings["root"]);
        Assert.DoesNotContain(_dir, Json(manifest), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("https://h/c?sv=1&sig=abc&x=1", "https://h/c")]
    [InlineData("https://h/c?sig=abc", "https://h/c")]
    [InlineData("postgres://u:p@db.local/app", "postgres://db.local/app")]
    [InlineData("Server=a;Pwd=zz;Database=b", "Server=a;Database=b")]
    [InlineData("AccountName=stx;SharedAccessKey=zz", "AccountName=stx")]
    [InlineData("Server=a;Password=\"ab;cd\";Database=b", "Server=a;Database=b")]
    [InlineData("Server=a;PWD={ab;cd};Database=b", "Server=a;Database=b")]
    [InlineData("postgres://u:pa/ss@db/app", "postgres://db/app")]
    [InlineData("postgres://u:p@ss@db/app", "postgres://db/app")]
    [InlineData("postgres://u:p?x#y@db/app", "postgres://db/app")]
    [InlineData("Server=a;Token=zz;Database=b", "Server=a;Database=b")]
    [InlineData("https://h/c?access_token=zz&client_secret=y&api_key=k&apikey=k&pwd=p&signature=s&a=1", "https://h/c")]
    [InlineData("Server=a;User Id=px;Database=b", "Server=a;Database=b")]
    [InlineData("Data Source=a;Initial Catalog=b;Client Secret=zz", "Data Source=a;Initial Catalog=b")]
    [InlineData("DataSource=a;InitialCatalog=b;Key=zz", "DataSource=a;InitialCatalog=b")]
    [InlineData("AccountName=stx;BlobEndpoint=https://stx.blob.core.windows.net/?sv=1&sig=zz", "AccountName=stx;BlobEndpoint=https://stx.blob.core.windows.net/")]
    [InlineData("x://h;password=zz;Database=b", "x://h;Database=b")]
    [InlineData("x://u:p@h/app;SasToken=zz;Port=5432", "x://h/app;Port=5432")]
    [InlineData("x://u:pa;ss@h/app;Database=b", "Database=b")]
    [InlineData("postgres://h/app?year=2024", "postgres://h/app")]
    [InlineData("https://h/c?sas=SECRET&X-Goog-Signature=S", "https://h/c")]
    [InlineData("data/year=2024/orders", "data/year=2024/orders")]
    [InlineData("a/b=c;Password=zz", "")]
    public void StripCredentials_removes_secrets(string input, string expected) =>
        Assert.Equal(expected, ManifestBuilder.StripCredentials(input));
}
