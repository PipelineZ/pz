using System.Text.Json.Nodes;
using Pz.Lsp;

namespace Pz.Lsp.Tests;

/// <summary>A throwaway project on disk: one local-files connection with two entities and the pipelines a test asks for.</summary>
internal sealed class ProjectFixture : IDisposable
{
    public ProjectFixture(string pipelineSql = "select 1 as id\n")
    {
        Root = Path.Combine(Path.GetTempPath(), "pz-lsp", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(Root, "pipelines"));
        Write("project.yml", "name: t\nversion: \"1\"\n");
        Write("connections.yml", "crm:\n  connector: localfiles\n  root: /data\n  entities:\n    orders:\n      read:\n        path: orders.csv\n        format: csv\n    customers:\n      read:\n        path: customers.csv\n        format: csv\n");
        Write("pipelines/a.sql", pipelineSql);
    }

    public string Root { get; }

    public string Path_(string file) => System.IO.Path.Combine(Root, file);

    public string Uri(string file) => LspServer.UriOf(Path_(file));

    public void Write(string file, string text)
    {
        var path = Path_(file);
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(path)!);
        File.WriteAllText(path, text);
    }

    public string Read(string file) => File.ReadAllText(Path_(file));

    public void Dispose() => Directory.Delete(Root, recursive: true);

    /// <summary>The call is split across two lines (PZ source() call must be on one line), which has a one-edit fix; the
    /// text before it holds a code point outside the BMP and a two-byte one, so a column counted in bytes or
    /// code points lands in the wrong place.</summary>
    public const string SplitCallSql = "select 'é\U0001F600' as tag, * from {{ source('crm',\n  'orders') }}\n";

    public static JsonObject Range(int line, int ch) => new()
    {
        ["start"] = new JsonObject { ["line"] = line, ["character"] = ch },
        ["end"] = new JsonObject { ["line"] = line, ["character"] = ch },
    };
}
