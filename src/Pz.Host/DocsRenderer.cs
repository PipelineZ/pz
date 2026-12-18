using System.Globalization;
using System.Text;
using Pz.Contracts;

namespace Pz.Host;

/// <summary>The catalog <c>pz docs</c> writes: files (project-relative to the output directory, forward slashes)
/// and how much of the project is documented.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record DocsOutput(IReadOnlyList<DocsFile> Files, DocsCoverage Coverage);

/// <summary>One generated file. <see cref="Content"/> uses LF line endings and ends with a newline.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record DocsFile(string Path, string Content);

/// <summary>Documentation coverage: nodes (pipelines, sources and sinks) with a description, and the known columns
/// of those nodes with one. <see cref="Undocumented"/> names what is missing, nodes first, in name order.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record DocsCoverage(
    int NodesDocumented, int Nodes, int ColumnsDocumented, int Columns, IReadOnlyList<string> Undocumented)
{
    /// <summary>Percent of nodes documented; 100 when the project has none.</summary>
    public double NodePercent => Nodes == 0 ? 100 : 100.0 * NodesDocumented / Nodes;

    /// <summary>Percent of known columns documented; 100 when no column is known.</summary>
    public double ColumnPercent => Columns == 0 ? 100 : 100.0 * ColumnsDocumented / Columns;
}

/// <summary>What <see cref="PzHost.RenderDocs"/> may add to the manifest: the text of project.yml's
/// <c>docs: intro:</c> file, and the latest run's results for row counts (<c>pz docs --runs</c>).</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record DocsOptions(string? IntroText = null, RunResults? LatestRun = null);

/// <summary>Renders a <see cref="Manifest"/> to markdown, a pure function of its inputs: names in ordinal order,
/// no timestamps, nothing read from disk. Text the author did not write is <c>_undocumented_</c>.</summary>
internal static class DocsRenderer
{
    internal const string Undocumented = "_undocumented_";

    public static DocsOutput Render(Manifest manifest, DocsOptions? options)
    {
        options ??= new DocsOptions();
        var nodes = manifest.Nodes.Where(n => n.Kind != "check").ToList();
        var fileNames = FileNames(nodes);
        var names = nodes.ToDictionary(n => n.Id, LineageGraph.DisplayName, StringComparer.Ordinal);
        var downstream = nodes
            .SelectMany(n => n.DependsOn.Select(d => (From: d, To: n.Id)))
            .Where(e => names.ContainsKey(e.From))
            .GroupBy(e => e.From, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => g.Select(e => e.To).ToList(), StringComparer.Ordinal);
        var runNodes = (options.LatestRun?.Nodes ?? []).ToDictionary(n => n.Id, StringComparer.Ordinal);

        var files = new List<DocsFile> { new("index.md", Index(manifest, nodes, names, fileNames, options)) };
        foreach (var connection in (manifest.Connections ?? []).OrderBy(c => c.Name, StringComparer.Ordinal))
        {
            files.Add(new($"connections/{Slug(connection.Name)}.md", Connection(connection)));
        }

        foreach (var node in nodes.OrderBy(n => fileNames[n.Id], StringComparer.Ordinal))
        {
            files.Add(new($"nodes/{fileNames[node.Id]}.md",
                Node(node, names, fileNames, downstream, runNodes, options.LatestRun)));
        }

        files.Add(new("lineage.md", Mermaid(nodes, names)));
        return new DocsOutput(files, Coverage(manifest));
    }

    public static DocsCoverage Coverage(Manifest manifest)
    {
        var nodes = manifest.Nodes.Where(n => n.Kind != "check")
            .OrderBy(n => LineageGraph.DisplayName(n), StringComparer.Ordinal).ToList();
        var missing = new List<string>();
        var documentedNodes = 0;
        var columns = 0;
        var documentedColumns = 0;
        var missingColumns = new List<string>();
        foreach (var node in nodes)
        {
            if (Present(node.Description))
            {
                documentedNodes++;
            }
            else
            {
                missing.Add($"node {LineageGraph.DisplayName(node)}");
            }

            foreach (var column in (node.OutputSchema ?? []).OrderBy(c => c.Name, StringComparer.Ordinal))
            {
                columns++;
                if (Present(column.Description))
                {
                    documentedColumns++;
                }
                else
                {
                    missingColumns.Add($"column {LineageGraph.DisplayName(node)}.{column.Name}");
                }
            }
        }

        return new DocsCoverage(documentedNodes, nodes.Count, documentedColumns, columns, [.. missing, .. missingColumns]);
    }

    private static string Index(Manifest manifest, List<ManifestNode> nodes, Dictionary<string, string> names,
        Dictionary<string, string> fileNames, DocsOptions options)
    {
        var md = new StringBuilder();
        md.Append("# ").Append(Cell(manifest.Docs?.Title is { Length: > 0 } title ? title : manifest.Project)).Append("\n\n");
        if (options.IntroText is { } intro && intro.Trim().Length > 0)
        {
            md.Append(Normalize(intro).TrimEnd('\n')).Append("\n\n");
        }

        foreach (var (heading, kind) in new[] { ("Sources", "source_load"), ("Pipelines", "pipeline"), ("Sinks", "sink_write") })
        {
            var group = nodes.Where(n => n.Kind == kind).OrderBy(n => names[n.Id], StringComparer.Ordinal).ToList();
            if (group.Count == 0)
            {
                continue;
            }

            md.Append("## ").Append(heading).Append("\n\n| Node | Owner | Description |\n| --- | --- | --- |\n");
            foreach (var node in group)
            {
                md.Append("| [").Append(Cell(names[node.Id])).Append("](nodes/").Append(fileNames[node.Id]).Append(".md) | ")
                    .Append(Text(node.Owner)).Append(" | ").Append(Text(node.Description)).Append(" |\n");
            }

            md.Append('\n');
        }

        var connections = (manifest.Connections ?? []).OrderBy(c => c.Name, StringComparer.Ordinal).ToList();
        if (connections.Count > 0)
        {
            md.Append("## Connections\n\n| Connection | Connector | Owner | Description |\n| --- | --- | --- | --- |\n");
            foreach (var connection in connections)
            {
                md.Append("| [").Append(Cell(connection.Name)).Append("](connections/").Append(Slug(connection.Name))
                    .Append(".md) | ").Append(Cell(connection.Connector)).Append(" | ").Append(Text(connection.Owner))
                    .Append(" | ").Append(Text(connection.Description)).Append(" |\n");
            }

            md.Append('\n');
        }

        md.Append("See [lineage](lineage.md) for how the nodes depend on each other.\n");
        return md.ToString();
    }

    private static string Connection(ManifestConnection connection)
    {
        var md = new StringBuilder();
        md.Append("# ").Append(Cell(connection.Name)).Append("\n\n");
        md.Append("- Connector: ").Append(Cell(connection.Connector)).Append('\n');
        md.Append("- Owner: ").Append(Text(connection.Owner)).Append("\n\n");
        md.Append(Paragraph(connection.Description)).Append("\n\n");
        foreach (var entity in (connection.Entities ?? []).OrderBy(e => e.Name, StringComparer.Ordinal))
        {
            md.Append("## ").Append(Cell(entity.Name)).Append("\n\n");
            md.Append("Owner: ").Append(Text(entity.Owner)).Append("\n\n");
            md.Append(Paragraph(entity.Description)).Append("\n\n");
            var columns = entity.Columns ?? [];
            if (columns.Count == 0)
            {
                continue;
            }

            md.Append("| Column | Type | Description | PII |\n| --- | --- | --- | --- |\n");
            foreach (var column in columns.OrderBy(c => c.Name, StringComparer.Ordinal))
            {
                md.Append("| ").Append(Cell(column.Name)).Append(" | ").Append(Cell(column.Type)).Append(" | ")
                    .Append(Text(column.Description)).Append(" | ").Append(Pii(column)).Append(" |\n");
            }

            md.Append('\n');
        }

        return md.ToString().TrimEnd('\n') + "\n";
    }

    private static string Node(ManifestNode node, Dictionary<string, string> names, Dictionary<string, string> fileNames,
        Dictionary<string, List<string>> downstream, Dictionary<string, RunNodeResult> runNodes, RunResults? run)
    {
        var md = new StringBuilder();
        md.Append("# ").Append(Cell(names[node.Id])).Append("\n\n");
        md.Append("- Kind: ").Append(node.Kind).Append('\n');
        md.Append("- Owner: ").Append(Text(node.Owner)).Append('\n');
        if (node.File is { Length: > 0 } file)
        {
            md.Append("- File: `").Append(file).Append("`\n");
        }

        if (node.Connection is { Length: > 0 } connection)
        {
            md.Append("- Connection: [").Append(Cell(connection)).Append("](../connections/").Append(Slug(connection)).Append(".md)\n");
        }

        if (run is not null && runNodes.TryGetValue(node.Id, out var result))
        {
            md.Append("- Latest run: ").Append(result.Status).Append(", ")
                .Append(result.Rows.ToString(CultureInfo.InvariantCulture)).Append(" rows (run `").Append(run.RunId).Append("`)\n");
        }

        md.Append('\n').Append(Paragraph(node.Description)).Append("\n\n");

        var upstream = node.DependsOn.Where(names.ContainsKey).OrderBy(d => names[d], StringComparer.Ordinal).ToList();
        var consumers = (downstream.TryGetValue(node.Id, out var d2) ? d2 : [])
            .OrderBy(d => names[d], StringComparer.Ordinal).ToList();
        Links(md, "Upstream", upstream, names, fileNames);
        Links(md, "Downstream", consumers, names, fileNames);

        var columns = node.OutputSchema ?? [];
        if (columns.Count > 0)
        {
            var lineage = (node.Lineage?.Columns ?? []).ToDictionary(c => c.Name, StringComparer.OrdinalIgnoreCase);
            md.Append("## Columns\n\n| Column | Type | Description | PII | Derived from |\n| --- | --- | --- | --- | --- |\n");
            foreach (var column in columns.OrderBy(c => c.Name, StringComparer.Ordinal))
            {
                var inputs = lineage.TryGetValue(column.Name, out var l)
                    ? string.Join(", ", l.Inputs
                        .Select(i => (i.Node is not null && names.TryGetValue(i.Node, out var n) ? n : i.Relation) + "." + i.Column)
                        .Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
                    : "";
                md.Append("| ").Append(Cell(column.Name)).Append(" | ").Append(Cell(column.Type)).Append(" | ")
                    .Append(Text(column.Description)).Append(" | ").Append(Pii(column)).Append(" | ")
                    .Append(Cell(inputs)).Append(" |\n");
            }

            md.Append('\n');
        }

        return md.ToString().TrimEnd('\n') + "\n";
    }

    private static void Links(StringBuilder md, string heading, List<string> ids, Dictionary<string, string> names,
        Dictionary<string, string> fileNames)
    {
        if (ids.Count == 0)
        {
            return;
        }

        md.Append("## ").Append(heading).Append("\n\n");
        foreach (var id in ids)
        {
            md.Append("- [").Append(Cell(names[id])).Append("](").Append(fileNames[id]).Append(".md)\n");
        }

        md.Append('\n');
    }

    private static string Mermaid(List<ManifestNode> nodes, Dictionary<string, string> names)
    {
        var ordered = nodes.OrderBy(n => names[n.Id], StringComparer.Ordinal).ThenBy(n => n.Id, StringComparer.Ordinal).ToList();
        var ids = ordered.Select((n, i) => (n.Id, Key: $"n{i}")).ToDictionary(x => x.Id, x => x.Key, StringComparer.Ordinal);
        var md = new StringBuilder("# Lineage\n\nEach node depends on the nodes with an arrow into it.\n\n```mermaid\ngraph LR\n");
        foreach (var node in ordered)
        {
            md.Append("  ").Append(ids[node.Id]).Append("[\"").Append(names[node.Id].Replace("\"", "'", StringComparison.Ordinal)).Append("\"]\n");
        }

        var edges = ordered
            .SelectMany(n => n.DependsOn.Where(ids.ContainsKey).Select(d => (From: ids[d], To: ids[n.Id])))
            .Distinct()
            .OrderBy(e => e.From, StringComparer.Ordinal).ThenBy(e => e.To, StringComparer.Ordinal);
        foreach (var (from, to) in edges)
        {
            md.Append("  ").Append(from).Append(" --> ").Append(to).Append('\n');
        }

        md.Append("```\n");
        return md.ToString();
    }

    /// <summary>One file name per node: the display name with anything but letters, digits, dot, dash and
    /// underscore replaced, made unique (in id order) with a numeric suffix.</summary>
    private static Dictionary<string, string> FileNames(List<ManifestNode> nodes)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        var used = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var node in nodes.OrderBy(n => LineageGraph.DisplayName(n), StringComparer.Ordinal)
            .ThenBy(n => n.Id, StringComparer.Ordinal))
        {
            var stem = Slug(LineageGraph.DisplayName(node));
            var name = stem;
            for (var i = 2; !used.Add(name); i++)
            {
                name = $"{stem}-{i.ToString(CultureInfo.InvariantCulture)}";
            }

            result[node.Id] = name;
        }

        return result;
    }

    private static string Slug(string name)
    {
        var slug = new string([.. name.Select(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '-' or '_' ? c : '_')]);
        return slug.Length == 0 || slug.All(c => c == '.') ? "_" : slug;
    }

    private static bool Present(string? text) => !string.IsNullOrWhiteSpace(text);

    private static string Pii(ManifestColumn column) =>
        column.Pii == true ? "yes" : column.InheritedPii == true ? "inherited" : "";

    /// <summary>Table cell text: the author's text, or the undocumented marker.</summary>
    private static string Text(string? text) => Present(text) ? Cell(text!) : Undocumented;

    private static string Paragraph(string? text) => Present(text) ? Normalize(text!).TrimEnd('\n') : Undocumented;

    /// <summary>A single-line, pipe-safe table cell: whitespace runs collapse, pipes and backslashes are escaped.</summary>
    private static string Cell(string text) =>
        string.Join(' ', text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            .Replace("\\", "\\\\", StringComparison.Ordinal).Replace("|", "\\|", StringComparison.Ordinal);

    private static string Normalize(string text) =>
        text.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n');
}
