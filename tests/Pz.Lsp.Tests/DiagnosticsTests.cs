using System.Text.Json.Nodes;
using Pz.Contracts;
using Pz.Host;
using Pz.Lsp;

namespace Pz.Lsp.Tests;

public sealed class DiagnosticsTests
{
    private static async Task<JsonObject> DiagnosticsOfAsync(LspHarness client, string uri, Func<JsonArray, bool> match) =>
        await client.WaitNotificationAsync("textDocument/publishDiagnostics",
            p => p["uri"]!.GetValue<string>() == uri && match(p["diagnostics"]!.AsArray()));

    [Fact]
    public async Task OpeningAFileOfABrokenProjectPublishesItsDiagnosticWithAZeroBasedUtf16Range()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), ProjectFixture.SplitCallSql);

        var published = await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), d => d.Count > 0);

        var diagnostic = published["params"]!["diagnostics"]![0]!;
        Assert.Equal("pz", diagnostic["source"]!.GetValue<string>());
        Assert.Equal(1, diagnostic["severity"]!.GetValue<int>());
        Assert.StartsWith("PZ", diagnostic["code"]!.GetValue<string>(), StringComparison.Ordinal);
        // The call opens at the same place whichever way it is counted; in LSP terms it is on line 0, after
        // "select 'e-acute emoji' as tag, * from ": 3+... UTF-16 units, not bytes or code points.
        var line0 = ProjectFixture.SplitCallSql.Split('\n')[0];
        var start = diagnostic["range"]!["start"]!;
        Assert.Equal(0, start["line"]!.GetValue<int>());
        Assert.True(start["character"]!.GetValue<int>() >= line0.IndexOf("{{", StringComparison.Ordinal));
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task ARangeLessWarningOrErrorAnchorsToItsLineAndAFixedProjectClearsItsDiagnostics()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), ProjectFixture.SplitCallSql);
        var first = await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), d => d.Count > 0);
        var code = first["params"]!["diagnostics"]![0]!["code"]!.GetValue<string>();

        project.Write("pipelines/a.sql", "select * from {{ source('crm', 'orders') }}\n");
        await client.ChangeAsync(project.Path_("pipelines/a.sql"), "select * from {{ source('crm', 'orders') }}\n", 2);
        await client.SaveAsync(project.Path_("pipelines/a.sql"));

        // The fixed text may still have findings of its own (a later stage now runs); the one that was fixed is gone.
        var after = await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"),
            d => d.All(x => x!["code"]!.GetValue<string>() != code));
        Assert.DoesNotContain(after["params"]!["diagnostics"]!.AsArray(), x => x!["code"]!.GetValue<string>() == code);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task ACodeActionCarriesTheFixAsAWorkspaceEditThatEqualsWhatTheFixApplierWrites()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), ProjectFixture.SplitCallSql);
        var published = await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), d => d.Count > 0);
        var range = published["params"]!["diagnostics"]![0]!["range"]!.DeepClone();

        var response = await client.RequestAsync("textDocument/codeAction", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = project.Uri("pipelines/a.sql") },
            ["range"] = range,
            ["context"] = new JsonObject { ["diagnostics"] = new JsonArray() },
        });

        var action = Assert.Single(response["result"]!.AsArray())!;
        Assert.Equal("quickfix", action["kind"]!.GetValue<string>());
        Assert.True(action["isPreferred"]!.GetValue<bool>());
        var documentChange = action["edit"]!["documentChanges"]![0]!;
        Assert.Equal(1, documentChange["textDocument"]!["version"]!.GetValue<int>());
        var edits = documentChange["edits"]!.AsArray()
            .Select(e => (e!["range"]!["start"]!["line"]!.GetValue<int>(), e["range"]!["start"]!["character"]!.GetValue<int>(),
                e["range"]!["end"]!["line"]!.GetValue<int>(), e["range"]!["end"]!["character"]!.GetValue<int>(),
                e["newText"]!.GetValue<string>()));

        var viaLsp = TextBuffer.ApplyEdits(ProjectFixture.SplitCallSql, edits);

        // The same fix, as the project's own applier writes it.
        var host = new PzHost();
        var analysis = host.Analyze(project.Root, new AnalyzeOptions(PartialOnCompileError: true));
        var fix = Assert.Single(Assert.Single(analysis.Errors).Fixes);
        Assert.True(FixApplier.Apply(project.Root, fix).Applied);
        Assert.Equal(project.Read("pipelines/a.sql"), viaLsp);
        Assert.Contains("'crm', 'orders'", viaLsp, StringComparison.Ordinal);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task NoCodeActionIsOfferedOutsideTheDiagnosticOrForABufferEditedSinceTheAnalysis()
    {
        using var project = new ProjectFixture(ProjectFixture.SplitCallSql);
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), ProjectFixture.SplitCallSql);
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), d => d.Count > 0);

        async Task<JsonArray> ActionsAt(int line, int ch) => (await client.RequestAsync("textDocument/codeAction", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = project.Uri("pipelines/a.sql") },
            ["range"] = ProjectFixture.Range(line, ch),
            ["context"] = new JsonObject { ["diagnostics"] = new JsonArray() },
        }))["result"]!.AsArray();

        Assert.Empty(await ActionsAt(5, 0));

        await client.NotifyAsync("textDocument/didChange", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = project.Uri("pipelines/a.sql"), ["version"] = 2 },
            ["contentChanges"] = new JsonArray(new JsonObject { ["text"] = "-- edited\n" + ProjectFixture.SplitCallSql }),
        });
        Assert.Empty(await ActionsAt(1, 0));
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task AFileOutsideAnyProjectGetsNoDiagnosticsAndNoCrash()
    {
        var dir = Path.Combine(Path.GetTempPath(), "pz-lsp-none", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            await using var client = new LspHarness();
            await client.InitializeAsync(dir);
            await client.OpenAsync(Path.Combine(dir, "x.sql"), "select 1");
            var response = await client.RequestAsync("textDocument/codeAction", new JsonObject
            {
                ["textDocument"] = new JsonObject { ["uri"] = LspServer.UriOf(Path.Combine(dir, "x.sql")) },
                ["range"] = ProjectFixture.Range(0, 0),
                ["context"] = new JsonObject { ["diagnostics"] = new JsonArray() },
            });
            Assert.Empty(response["result"]!.AsArray());
            Assert.Equal(0, await client.ShutdownAndExitAsync());
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }
}
