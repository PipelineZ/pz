using System.Text.Json.Nodes;

namespace Pz.Lsp.Tests;

/// <summary>Diagnostics follow the unsaved buffer (the server lays every open buffer over the saved project), and go to
/// definition jumps from a ref()/source()/sink() call to what it names.</summary>
public sealed class OverlayAndDefinitionTests
{
    private const string Broken = "select * from {{ ref('missing_one') }}\n";

    /// <summary>A buffer is clean when it has no error (a warning, such as an unused pipeline, may stay).</summary>
    private static bool Clean(JsonArray d) => d.All(x => x!["severity"]?.GetValue<int>() != 1);

    private static bool HasError(JsonArray d) => !Clean(d);

    private static Task<JsonObject> DiagnosticsOfAsync(LspHarness client, string uri, Func<JsonArray, bool> match) =>
        client.WaitNotificationAsync("textDocument/publishDiagnostics",
            p => p["uri"]!.GetValue<string>() == uri && match(p["diagnostics"]!.AsArray()));

    [Fact]
    public async Task An_unsaved_edit_is_analysed_and_closing_the_buffer_returns_to_the_saved_file()
    {
        using var project = new ProjectFixture();
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        var path = project.Path_("pipelines/a.sql");
        await client.OpenAsync(path, "select 1 as id\n");
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), Clean);

        await client.ChangeAsync(path, Broken, 2);
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), HasError);
        Assert.Equal("select 1 as id\n", project.Read("pipelines/a.sql"));

        await client.NotifyAsync("textDocument/didClose", new JsonObject
        {
            ["textDocument"] = new JsonObject { ["uri"] = project.Uri("pipelines/a.sql") },
        });
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), Clean);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    [Fact]
    public async Task A_new_unsaved_file_is_part_of_the_project()
    {
        using var project = new ProjectFixture("select * from {{ ref('b') }}\n");
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), "select * from {{ ref('b') }}\n");
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), HasError);

        // pipelines/b.sql exists only in the editor.
        await client.OpenAsync(project.Path_("pipelines/b.sql"), "select 1 as id\n");
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), Clean);
        Assert.False(File.Exists(project.Path_("pipelines/b.sql")));
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }

    private static JsonObject At(string uri, int line, int character) => new()
    {
        ["textDocument"] = new JsonObject { ["uri"] = uri },
        ["position"] = new JsonObject { ["line"] = line, ["character"] = character },
    };

    [Fact]
    public async Task Definition_of_a_ref_opens_the_pipeline_and_of_a_source_opens_its_entity()
    {
        const string A = "select *\nfrom {{ ref('b') }}\njoin {{ source('crm', 'customers') }} using (id)\n";
        using var project = new ProjectFixture(A);
        project.Write("pipelines/b.sql", "select 1 as id\n");
        await using var client = new LspHarness();
        await client.InitializeAsync(project.Root);
        await client.OpenAsync(project.Path_("pipelines/a.sql"), A);
        await DiagnosticsOfAsync(client, project.Uri("pipelines/a.sql"), _ => true);

        var toRef = await client.RequestAsync("textDocument/definition", At(project.Uri("pipelines/a.sql"), 1, 10));
        Assert.Equal(project.Uri("pipelines/b.sql"), toRef["result"]!["uri"]!.GetValue<string>());

        var toSource = await client.RequestAsync("textDocument/definition", At(project.Uri("pipelines/a.sql"), 2, 12));
        Assert.Equal(project.Uri("connections.yml"), toSource["result"]!["uri"]!.GetValue<string>());
        var line = toSource["result"]!["range"]!["start"]!["line"]!.GetValue<int>();
        Assert.Equal("    customers:", project.Read("connections.yml").Split('\n')[line]);

        var nowhere = await client.RequestAsync("textDocument/definition", At(project.Uri("pipelines/a.sql"), 0, 2));
        Assert.Null(nowhere["result"]);
        Assert.Equal(0, await client.ShutdownAndExitAsync());
    }
}
