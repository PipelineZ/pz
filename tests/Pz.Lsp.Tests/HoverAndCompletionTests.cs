using System.Text.Json.Nodes;
using Pz.Lsp;

namespace Pz.Lsp.Tests;

public sealed class HoverAndCompletionTests
{
    private static async Task OpenAndAnalyseAsync(LspHarness client, ProjectFixture project, string file, string text)
    {
        await client.OpenAsync(project.Path_(file), text);
        await client.WaitNotificationAsync("textDocument/publishDiagnostics", p => p["uri"]!.GetValue<string>() == project.Uri(file));
    }

    private static Task<JsonObject> AskAsync(LspHarness client, string method, ProjectFixture project, string file, int line, int ch) =>
        client.RequestAsync(method, new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = project.Uri(file) },
            ["position"] = new JsonObject { ["line"] = line, ["character"] = ch },
        });

    private static string[] Labels(JsonObject response) =>
        [.. response["result"]!["items"]!.AsArray().Select(i => i!["label"]!.GetValue<string>()).Order(StringComparer.Ordinal)];

    [Fact]
    public async Task HoverOverARefShowsTheCompiledSqlOfThatPipelineAtAUtf16Column()
    {
        using var project = new ProjectFixture("select 7 as marker_column\n");
        var b = "select 'é\U0001F600' as tag, * from {{ ref('a') }}\n";
        project.Write("pipelines/b.sql", b);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await OpenAndAnalyseAsync(client, project, "pipelines/b.sql", b);

        var hover = await AskAsync(client, "textDocument/hover", project, "pipelines/b.sql", 0, b.IndexOf("ref(", StringComparison.Ordinal) + 2);

        var value = hover["result"]!["contents"]!["value"]!.GetValue<string>();
        Assert.Contains("**a** (pipeline)", value, StringComparison.Ordinal);
        Assert.Contains("```sql", value, StringComparison.Ordinal);
        Assert.Contains("select 7 as marker_column", value, StringComparison.Ordinal);
        // The hovered range is the ref() call, in UTF-16 units: the emoji before it counts two.
        Assert.Equal(b.IndexOf("ref(", StringComparison.Ordinal), hover["result"]!["range"]!["start"]!["character"]!.GetValue<int>());
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task HoverOnAPipelineFileWithNoCallShowsItsOwnNodeAndNeverAnEnvironmentValue()
    {
        const string Canary = "LSP_CANARY_SECRET_9f3a";
        Environment.SetEnvironmentVariable("LSP_CANARY_VAR", Canary);
        try
        {
            using var project = new ProjectFixture("select '{{ env(\"LSP_CANARY_VAR\") }}' as s\n");
            await using var client = new LspHarness();
            await client.InitializeAsync(project.Root);
            await OpenAndAnalyseAsync(client, project, "pipelines/a.sql", project.Read("pipelines/a.sql"));

            var hover = await AskAsync(client, "textDocument/hover", project, "pipelines/a.sql", 0, 3);

            var value = hover["result"]!["contents"]!["value"]!.GetValue<string>();
            Assert.Contains("**a** (pipeline)", value, StringComparison.Ordinal);
            Assert.Contains("pzvar_LSP_CANARY_VAR", value, StringComparison.Ordinal);
            Assert.DoesNotContain(Canary, value, StringComparison.Ordinal);
            Assert.Equal(0, await client.ShutdownAndExitAsync());
        }
        finally
        {
            Environment.SetEnvironmentVariable("LSP_CANARY_VAR", null);
        }
    }

    [Fact]
    public async Task HoverOverAConnectionOptionShowsItsDocAndAnUnknownKeyNamesTheNearest()
    {
        using var project = new ProjectFixture();
        const string Yml = "crm:\n  connector: localfiles\n  root: /data\n  rooot: /x\n";
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await OpenAndAnalyseAsync(client, project, "connections.yml", Yml);

        var connector = await AskAsync(client, "textDocument/hover", project, "connections.yml", 1, 4);
        Assert.Contains("**connector**", connector["result"]!["contents"]!["value"]!.GetValue<string>(), StringComparison.Ordinal);
        var root = await AskAsync(client, "textDocument/hover", project, "connections.yml", 2, 3);
        Assert.Contains("**root**", root["result"]!["contents"]!["value"]!.GetValue<string>(), StringComparison.Ordinal);
        var typo = await AskAsync(client, "textDocument/hover", project, "connections.yml", 3, 3);
        Assert.Contains("Did you mean `root`", typo["result"]!["contents"]!["value"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.DoesNotContain("/data", root["result"]!["contents"]!["value"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task CompletionOffersPipelineConnectionAndEntityNamesInsideTheCallsArguments()
    {
        using var project = new ProjectFixture("select 1 as id\n");
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        const string Text = "select 'hé\U0001F600' as t from {{ ref('') }}, {{ source('') }}, {{ source('crm', '') }}\n";
        // b.sql does not compile (empty names), so the pipeline names offered are the ones of the last analysis that did.
        await OpenAndAnalyseAsync(client, project, "pipelines/a.sql", project.Read("pipelines/a.sql"));
        project.Write("pipelines/b.sql", Text);
        await OpenAndAnalyseAsync(client, project, "pipelines/b.sql", Text);

        Task<JsonObject> At(string marker) =>
            AskAsync(client, "textDocument/completion", project, "pipelines/b.sql", 0, Text.IndexOf(marker, StringComparison.Ordinal));

        Assert.Equal(["a"], Labels(await At("') }}, {{ source('')")));
        Assert.Equal(["crm"], Labels(await At("') }}, {{ source('crm'")));
        Assert.Equal(["customers", "orders"], Labels(await At("') }}\n")));
        // Outside any call: nothing, not a guess.
        Assert.Empty(Labels(await AskAsync(client, "textDocument/completion", project, "pipelines/b.sql", 0, 5)));
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task CompletionStillOffersConnectionsWhileTheProjectFailsToCompile()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        const string Text = "select * from {{ source('') }}\n";
        project.Write("pipelines/b.sql", Text);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await OpenAndAnalyseAsync(client, project, "pipelines/b.sql", Text);

        var response = await AskAsync(client, "textDocument/completion", project, "pipelines/b.sql", 0, Text.IndexOf("')", StringComparison.Ordinal));

        Assert.Equal(["crm"], Labels(response));
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task CompletionInConnectionsYmlOffersKeysAndConnectorNames()
    {
        using var project = new ProjectFixture();
        const string Yml = "crm:\n  connector: localfiles\n  \nother:\n  connector: lo\n";
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await OpenAndAnalyseAsync(client, project, "connections.yml", Yml);

        var values = Labels(await AskAsync(client, "textDocument/completion", project, "connections.yml", 4, 15));
        Assert.Contains("localfiles", values);
        Assert.Contains("postgres", values);
        var keys = Labels(await AskAsync(client, "textDocument/completion", project, "connections.yml", 2, 2));
        Assert.Contains("connector", keys);
        Assert.Contains("entities", keys);
        Assert.Contains("root", keys);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }
}
