using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Pz.Contracts;

namespace Pz.Lsp;

public sealed partial class LspServer
{
    private const int HoverSqlLineCap = 200;

    [GeneratedRegex(@"\b(?<fn>ref|source|sink)\(\s*(?<q1>['""])(?<a>[^'""]*)\k<q1>(?:\s*,\s*(?<q2>['""])(?<b>[^'""]*)\k<q2>)?")]
    private static partial Regex CallPattern();

    // The text before the cursor, ending inside an unclosed quoted argument of a ref()/source()/sink() call.
    // A partial call that is not of one of these shapes yields no completion rather than a guess.
    [GeneratedRegex(@"\bref\(\s*(?<q>['""])(?<partial>[^'""]*)$")]
    private static partial Regex RefArgument();

    [GeneratedRegex(@"\b(?<fn>source|sink)\(\s*(?<q>['""])(?<partial>[^'""]*)$")]
    private static partial Regex ConnectionArgument();

    [GeneratedRegex(@"\b(?<fn>source|sink)\(\s*(?<q1>['""])(?<conn>[^'""]*)\k<q1>\s*,\s*(?<q>['""])(?<partial>[^'""]*)$")]
    private static partial Regex EntityArgument();

    private sealed record Cursor(string Path, TextBuffer Buffer, int Line, int Character, ProjectState? State);

    private Cursor? CursorOf(JsonObject? p)
    {
        var uri = p?["textDocument"]?["uri"]?.GetValue<string>();
        if (uri is null || PathOf(uri) is not { } path || BufferFor(path) is not { } buffer)
        {
            return null;
        }

        var (line, character) = Pos(p!["position"]);
        return new Cursor(path, buffer, line, character, StateFor(path));
    }

    private static bool IsConnectionsFile(string path) => Path.GetFileName(path) == "connections.yml";

    // ---- hover ----

    private JsonNode? Hover(JsonObject? p)
    {
        if (CursorOf(p) is not { } c)
        {
            return null;
        }

        var line = c.Buffer.Line(c.Line);
        if (IsConnectionsFile(c.Path))
        {
            return OptionHover(c, line);
        }

        if (!c.Path.EndsWith(".sql", StringComparison.OrdinalIgnoreCase) || c.State?.Manifest is not { } manifest)
        {
            return null;
        }

        ManifestNode? node = null;
        var (start, end) = (0, line.Length);
        foreach (Match m in CallPattern().Matches(line))
        {
            if (c.Character < m.Index || c.Character > m.Index + m.Length)
            {
                continue;
            }

            (start, end) = (m.Index, m.Index + m.Length);
            var (a, b) = (m.Groups["a"].Value, m.Groups["b"].Success ? m.Groups["b"].Value : null);
            node = m.Groups["fn"].Value == "ref"
                ? manifest.Nodes.FirstOrDefault(n => n.Kind == "pipeline" && n.Name == a)
                : manifest.Nodes.FirstOrDefault(n => n.Connection == a && n.Entity == b
                    && n.Kind == (m.Groups["fn"].Value == "source" ? "source_load" : "sink_write"));
            break;
        }

        if (node is null)
        {
            var relative = Path.GetRelativePath(c.State.Root, c.Path).Replace('\\', '/');
            node = manifest.Nodes.FirstOrDefault(n => n.Kind == "pipeline" && n.File?.Replace('\\', '/') == relative);
        }

        return node is null ? null : MarkdownHover(NodeMarkdown(c.State, manifest, node), c.Line, start, end);
    }

    private static JsonObject MarkdownHover(string markdown, int line, int from, int to) => new()
    {
        ["contents"] = new JsonObject { ["kind"] = "markdown", ["value"] = markdown },
        ["range"] = LspRange(line, from, line, to),
    };

    private string NodeMarkdown(ProjectState state, Manifest manifest, ManifestNode node)
    {
        var md = new StringBuilder();
        md.Append("**").Append(node.Name).Append("** (").Append(node.Kind.Replace('_', ' ')).Append(')');
        if (node.Connection is not null)
        {
            md.Append(" -- `").Append(node.Connection).Append('.').Append(node.Entity).Append('`');
        }

        md.Append("\n\n");
        if (node.Kind == "pipeline")
        {
            // Compiled with environment variables as placeholders, so no value from this machine reaches the editor.
            state.Sql ??= _host.PipelineSql(state.Root, state.Overlay).Value;
            if (state.Sql is not null && state.Sql.TryGetValue(node.Name, out var sql))
            {
                var lines = sql.TrimEnd().Split('\n');
                md.Append("```sql\n").Append(string.Join('\n', lines.Take(HoverSqlLineCap))).Append("\n```\n");
                if (lines.Length > HoverSqlLineCap)
                {
                    md.Append($"\n_{lines.Length - HoverSqlLineCap} more lines; run `pz compile` for the whole text._\n");
                }
            }
            else
            {
                md.Append("_The compiled SQL is not available while the project does not compile._\n");
            }
        }

        if (node.OutputSchema is { Count: > 0 } schema)
        {
            md.Append("\nColumns: ").Append(string.Join(", ", schema.Select(col => $"`{col.Name}` {col.Type}"))).Append('\n');
        }

        var names = manifest.Nodes.ToDictionary(n => n.Id, n => n.Name, StringComparer.Ordinal);
        if (node.DependsOn.Count > 0)
        {
            md.Append("\nUpstream: ").Append(string.Join(", ", node.DependsOn.Select(id => $"`{names.GetValueOrDefault(id, id)}`"))).Append('\n');
        }

        return md.ToString();
    }

    private static JsonNode? OptionHover(Cursor c, string line)
    {
        if (YamlPath.Key(line) is not { } k || c.Character < k.Indent || c.Character > k.Indent + k.Key.Length)
        {
            return null;
        }

        var parents = YamlPath.Parents(c.Buffer, c.Line, k.Indent);
        var connector = parents.Count > 0 ? YamlPath.ConnectorOf(c.Buffer, parents[0]) : null;
        var path = (IReadOnlyList<string>)parents;
        var option = ConnectorDocs.Find(connector, path, k.Key);
        string markdown;
        if (option is not null)
        {
            markdown = $"**{option.Name}**" + (option.Type is null ? "" : $" ({option.Type})") + "\n\n"
                + (option.Description ?? "No description published.")
                + (option.Enum.Count > 0 ? $"\n\nOne of: {string.Join(", ", option.Enum.Select(e => $"`{e}`"))}" : "")
                + (option.Default is { Length: > 0 } d ? $"\n\nDefault: `{d}`" : "");
        }
        else if (parents.Count > 0 && ConnectorDocs.OptionsAt(connector, path).Count > 0)
        {
            var near = ConnectorDocs.Nearest(ConnectorDocs.OptionsAt(connector, path).Select(o => o.Name), k.Key);
            markdown = $"`{k.Key}` is not an option of this {(parents.Count == 1 ? "connection" : "entity block")}."
                + (near is null ? "" : $" Did you mean `{near}`?");
        }
        else
        {
            return null;
        }

        return MarkdownHover(markdown, c.Line, k.Indent, k.Indent + k.Key.Length);
    }

    // ---- definition ----

    /// <summary>Go to definition from a SQL file: <c>ref('x')</c> opens the pipeline file of <c>x</c>;
    /// <c>source('c', 'e')</c> and <c>sink('c', 'e')</c> open connections.yml at entity <c>e</c> of connection
    /// <c>c</c> (at <c>c</c> when the entity is declared only at call sites). Null when the cursor is on no such call
    /// or the target is unknown.</summary>
    private JsonNode? Definition(JsonObject? p)
    {
        if (CursorOf(p) is not { } c || c.State is not { } state
            || !c.Path.EndsWith(".sql", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var line = c.Buffer.Line(c.Line);
        foreach (Match m in CallPattern().Matches(line))
        {
            if (c.Character < m.Index || c.Character > m.Index + m.Length)
            {
                continue;
            }

            var (a, b) = (m.Groups["a"].Value, m.Groups["b"].Success ? m.Groups["b"].Value : null);
            if (m.Groups["fn"].Value == "ref")
            {
                var file = state.Manifest?.Nodes.FirstOrDefault(n => n.Kind == "pipeline" && n.Name == a)?.File;
                return file is null ? null : Location(state.Root, file, 0, 0);
            }

            return EntityLocation(state.Root, a, b);
        }

        return null;
    }

    private JsonObject Location(string root, string file, int line, int character) => new()
    {
        ["uri"] = UriForFile(root, file),
        ["range"] = LspRange(line, character, line, character),
    };

    /// <summary>The line of <paramref name="entity"/> under <paramref name="connection"/> in connections.yml (the
    /// buffer when it is open): the connection is a top-level key, the entity a key under its <c>entities:</c>.</summary>
    private JsonObject? EntityLocation(string root, string connection, string? entity)
    {
        if (BufferFor(Path.Combine(root, "connections.yml")) is not { } yml)
        {
            return null;
        }

        int? connectionLine = null;
        int? entitiesIndent = null;
        for (var i = 0; i < yml.LineCount; i++)
        {
            var text = yml.Line(i);
            if (YamlPath.Key(text) is not { } key)
            {
                continue;
            }

            if (key.Indent == 0)
            {
                if (connectionLine is not null)
                {
                    break; // the next connection: the entity is not declared here
                }

                if (key.Key == connection)
                {
                    connectionLine = i;
                }

                continue;
            }

            if (connectionLine is null || entity is null)
            {
                continue;
            }

            if (key.Key == "entities" && entitiesIndent is null)
            {
                entitiesIndent = key.Indent;
            }
            else if (entitiesIndent is { } under && key.Indent > under && key.Key == entity)
            {
                return Location(root, "connections.yml", i, key.Indent);
            }
        }

        return connectionLine is { } at ? Location(root, "connections.yml", at, 0) : null;
    }

    // ---- completion ----

    private JsonNode? Completion(JsonObject? p)
    {
        var items = new JsonArray();
        if (CursorOf(p) is { } c)
        {
            var before = c.Buffer.Line(c.Line)[..Math.Min(c.Character, c.Buffer.Line(c.Line).Length)];
            if (IsConnectionsFile(c.Path))
            {
                YamlCompletions(c, before, items);
            }
            else if (c.Path.EndsWith(".sql", StringComparison.OrdinalIgnoreCase) && c.State?.Manifest is { } manifest)
            {
                SqlCompletions(c, manifest, before, items);
            }
        }

        return new JsonObject { ["isIncomplete"] = false, ["items"] = items };
    }

    private static void Add(JsonArray items, Cursor c, int replaceFrom, string label, int kind, string? detail = null) =>
        items.Push(new JsonObject
        {
            ["label"] = label,
            ["kind"] = kind,
            ["detail"] = detail,
            ["textEdit"] = new JsonObject
            {
                ["range"] = LspRange(c.Line, replaceFrom, c.Line, c.Character),
                ["newText"] = label,
            },
        });

    private static void SqlCompletions(Cursor c, Manifest manifest, string before, JsonArray items)
    {
        const int Module = 9;
        const int Value = 12;
        if (EntityArgument().Match(before) is { Success: true } e)
        {
            var connection = manifest.Connections?.FirstOrDefault(x => x.Name == e.Groups["conn"].Value);
            foreach (var entity in connection?.Entities ?? [])
            {
                Add(items, c, e.Groups["partial"].Index, entity.Name, Value, connection!.Name);
            }
        }
        else if (ConnectionArgument().Match(before) is { Success: true } s)
        {
            foreach (var connection in manifest.Connections ?? [])
            {
                Add(items, c, s.Groups["partial"].Index, connection.Name, Module, connection.Connector);
            }
        }
        else if (RefArgument().Match(before) is { Success: true } r)
        {
            foreach (var node in manifest.Nodes.Where(n => n.Kind == "pipeline"))
            {
                Add(items, c, r.Groups["partial"].Index, node.Name, Value, "pipeline");
            }
        }
    }

    private void YamlCompletions(Cursor c, string before, JsonArray items)
    {
        const int Property = 10;
        const int EnumMember = 20;
        var key = YamlPath.Key(before + "x");
        if (key is null)
        {
            var bare = Regex.Match(before, @"^(?<indent> *)(?<partial>[A-Za-z0-9_.\-]*)$");
            if (!bare.Success)
            {
                return;
            }

            // A key being typed: the options valid in the mapping this indentation belongs to.
            var parents = YamlPath.Parents(c.Buffer, c.Line, bare.Groups["indent"].Length);
            var connector = parents.Count > 0 ? YamlPath.ConnectorOf(c.Buffer, parents[0]) : null;
            foreach (var candidate in ConnectorDocs.OptionsAt(connector, parents))
            {
                Add(items, c, bare.Groups["partial"].Index, candidate.Name, Property, candidate.Type);
            }

            return;
        }

        // A value being typed after `key:`.
        var valueMatch = Regex.Match(before, @"^(?<indent> *)(?<key>[A-Za-z0-9_.\-]+)\s*:\s*(?<partial>[^\s#]*)$");
        if (!valueMatch.Success)
        {
            return;
        }

        var indent = valueMatch.Groups["indent"].Length;
        var path = YamlPath.Parents(c.Buffer, c.Line, indent);
        var name = valueMatch.Groups["key"].Value;
        var from = valueMatch.Groups["partial"].Index;
        if (name == "connector" && path.Count == 1)
        {
            foreach (var connector in ConnectorDocs.ConnectorNames)
            {
                Add(items, c, from, connector, EnumMember);
            }

            return;
        }

        var owner = path.Count > 0 ? YamlPath.ConnectorOf(c.Buffer, path[0]) : null;
        if (ConnectorDocs.Find(owner, path, name) is { } option)
        {
            foreach (var value in option.Enum)
            {
                Add(items, c, from, value, EnumMember);
            }

            if (option.Type == "boolean")
            {
                Add(items, c, from, "true", EnumMember);
                Add(items, c, from, "false", EnumMember);
            }
        }
    }
}
