namespace Pz.Connector.Postgres.Tests;

/// <summary>The Postgres image the container fixtures run: <c>postgres:16-alpine</c>, or the image named by
/// <c>PZ_TEST_POSTGRES_IMAGE</c> (for example <c>postgres:14-alpine</c> or <c>postgres:17-alpine</c>) to run the
/// same tests against another server version.</summary>
internal static class PostgresTestImage
{
    public static string Name =>
        Environment.GetEnvironmentVariable("PZ_TEST_POSTGRES_IMAGE") is { Length: > 0 } image ? image : "postgres:16-alpine";
}
