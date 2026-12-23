namespace Pz.Contracts;

/// <summary>Pure walks over the column lineage of a <see cref="Manifest"/>: transitive upstream and downstream
/// edges, and the resolution of a name as written (<c>orders</c>, <c>crm.orders</c>, <c>orders.total</c>) to a
/// node and column. Shared by the CLI, the MCP tool and any other consumer of the contract, so they cannot drift.
/// Started at a node, a walk follows whole nodes and reports each one's filter and join columns too; started at a
/// column, it follows columns only. A node without <see cref="ManifestNode.Lineage"/> (a source load, or a pipeline whose SQL could not be
/// analysed) is a leaf upstream and has no consumers downstream through it.</summary>
public static class LineageGraph
{
    /// <summary>The name a person uses for a node: its <see cref="ManifestNode.Label"/>, else <c>connection.entity</c>
    /// for a source or sink, else its name.</summary>
    public static string DisplayName(ManifestNode node) =>
        node.Label is { Length: > 0 } label ? label
        : node.Connection is { Length: > 0 } c && node.Entity is { Length: > 0 } e ? $"{c}.{e}" : node.Name;

    /// <summary>The nodes a reference can mean: matched by id, then by <see cref="ManifestNode.Name"/>, then by
    /// <see cref="DisplayName"/>. Several matches are ordered pipeline, source load, sink write.</summary>
    public static IReadOnlyList<ManifestNode> FindNodes(Manifest manifest, string reference)
    {
        foreach (var match in new Func<ManifestNode, bool>[]
        {
            n => string.Equals(n.Id, reference, StringComparison.Ordinal),
            n => string.Equals(n.Name, reference, StringComparison.Ordinal),
            n => string.Equals(DisplayName(n), reference, StringComparison.Ordinal),
        })
        {
            var found = manifest.Nodes.Where(match).OrderBy(KindRank).ToList();
            if (found.Count > 0)
            {
                return found;
            }
        }

        return [];
    }

    /// <summary>Resolves <paramref name="reference"/> as a node, or as a node and a column split at any dot (a
    /// connection.entity name holds one itself). Null when no node matches. <c>KnownColumn</c> is false when the
    /// node resolved but the column is not one of its columns, so a caller can name a near miss.</summary>
    public static (ManifestNode Node, string? Column, bool KnownColumn)? Resolve(Manifest manifest, string reference)
    {
        if (FindNodes(manifest, reference) is { Count: > 0 } whole)
        {
            return (whole[0], null, true);
        }

        (ManifestNode, string?, bool)? unknownColumn = null;
        for (var dot = reference.LastIndexOf('.'); dot > 0; dot = reference.LastIndexOf('.', dot - 1))
        {
            if (FindNodes(manifest, reference[..dot]) is not { Count: > 0 } nodes)
            {
                continue;
            }

            var column = reference[(dot + 1)..];
            foreach (var node in nodes)
            {
                if (ColumnNames(node).FirstOrDefault(c => Same(c, column)) is { } real)
                {
                    return (node, real, true);
                }
            }

            unknownColumn ??= (nodes[0], column, false);
        }

        return unknownColumn;
    }

    /// <summary>The pii marks carried down the column lineage: a column whose lineage reads (as an output input) a
    /// column marked <see cref="ManifestColumn.Pii"/>, or one that already inherits, is returned with
    /// <see cref="ManifestColumn.InheritedPii"/> set, unless it is marked itself. Only columns a node's output
    /// schema lists are marked, and an opaque column (no known inputs) is never guessed. A pure function of the
    /// manifest; nothing is written anywhere.</summary>
    public static Manifest PiiClosure(Manifest manifest)
    {
        var marked = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        foreach (var node in manifest.Nodes)
        {
            var pii = (node.OutputSchema ?? []).Where(c => c.Pii == true).Select(c => c.Name);
            marked[node.Id] = new HashSet<string>(pii, StringComparer.OrdinalIgnoreCase);
        }

        var inherited = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        bool changed;
        do
        {
            changed = false;
            foreach (var node in manifest.Nodes.Where(n => n.Lineage is not null))
            {
                foreach (var column in node.Lineage!.Columns)
                {
                    if (marked[node.Id].Contains(column.Name))
                    {
                        continue;
                    }

                    var derived = column.Inputs.Any(i =>
                        i.Node is not null && marked.TryGetValue(i.Node, out var upstream) && upstream.Contains(i.Column));
                    if (derived && marked[node.Id].Add(column.Name))
                    {
                        if (!inherited.TryGetValue(node.Id, out var set))
                        {
                            inherited[node.Id] = set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        }

                        set.Add(column.Name);
                        changed = true;
                    }
                }
            }
        }
        while (changed);

        if (inherited.Count == 0)
        {
            return manifest;
        }

        return manifest with
        {
            Nodes = [.. manifest.Nodes.Select(n => !inherited.TryGetValue(n.Id, out var names) || n.OutputSchema is null
                ? n
                : n with
                {
                    OutputSchema = [.. n.OutputSchema.Select(c => names.Contains(c.Name) ? c with { InheritedPii = true } : c)],
                })],
        };
    }

    /// <summary>The names of the columns a node produces: its lineage when it has one, else its output schema.</summary>
    public static IReadOnlyList<string> ColumnNames(ManifestNode node) =>
        node.Lineage is { } lineage ? [.. lineage.Columns.Select(c => c.Name)]
        : node.OutputSchema is { } schema ? [.. schema.Select(c => c.Name)]
        : [];

    /// <summary>Every edge within <paramref name="depth"/> hops of a node, or of one of its columns, in the given
    /// direction. A node-level walk starts from all of the node's columns.</summary>
    public static LineageSlice Walk(
        Manifest manifest, ManifestNode node, string? column, LineageDirection direction, int depth = int.MaxValue)
    {
        var edges = new List<LineageEdge>();
        if (direction is LineageDirection.Upstream or LineageDirection.Both)
        {
            edges.AddRange(WalkUp(manifest, node, column, depth));
        }

        if (direction is LineageDirection.Downstream or LineageDirection.Both)
        {
            edges.AddRange(WalkDown(manifest, node, column, depth));
        }

        return new LineageSlice
        {
            Node = node.Id,
            Column = column,
            Direction = direction switch
            {
                LineageDirection.Upstream => "upstream",
                LineageDirection.Downstream => "downstream",
                _ => "both",
            },
            Edges = edges,
        };
    }

    private static IEnumerable<LineageEdge> WalkUp(Manifest manifest, ManifestNode start, string? column, int depth)
    {
        var byId = manifest.Nodes.ToDictionary(n => n.Id, StringComparer.Ordinal);
        var seen = new HashSet<(string, string?)>();
        var level = new List<(ManifestNode Node, string? Column)> { (start, column) };
        for (var hop = 1; hop <= depth && level.Count > 0; hop++)
        {
            var next = new List<(ManifestNode, string?)>();
            foreach (var (node, col) in level)
            {
                if (!seen.Add((node.Id, col)) || node.Lineage is not { } lineage)
                {
                    continue;
                }

                foreach (var output in lineage.Columns.Where(c => col is null || Same(c.Name, col)))
                {
                    foreach (var input in output.Inputs)
                    {
                        yield return Edge(input, node.Id, output.Name, LineageRoles.Output, output, hop);
                        if (input.Node is not null && byId.TryGetValue(input.Node, out var upstream))
                        {
                            next.Add((upstream, column is null ? null : input.Column));
                        }
                    }
                }

                if (col is not null)
                {
                    continue;
                }

                foreach (var (inputs, role) in new[] { (lineage.FilterOnly, LineageRoles.Filter), (lineage.JoinKeys, LineageRoles.Join) })
                {
                    foreach (var input in inputs)
                    {
                        yield return Edge(input, node.Id, null, role, null, hop);
                        if (input.Node is not null && byId.TryGetValue(input.Node, out var upstream))
                        {
                            next.Add((upstream, null));
                        }
                    }
                }
            }

            level = next;
        }
    }

    private static IEnumerable<LineageEdge> WalkDown(Manifest manifest, ManifestNode start, string? column, int depth)
    {
        var seen = new HashSet<(string, string?)>();
        var level = new List<(string Node, string? Column)> { (start.Id, column) };
        for (var hop = 1; hop <= depth && level.Count > 0; hop++)
        {
            var next = new List<(string, string?)>();
            foreach (var (nodeId, col) in level)
            {
                if (!seen.Add((nodeId, col)))
                {
                    continue;
                }

                foreach (var consumer in manifest.Nodes.Where(n => n.Lineage is not null))
                {
                    var lineage = consumer.Lineage!;
                    foreach (var output in lineage.Columns)
                    {
                        foreach (var input in output.Inputs.Where(i => Feeds(i, nodeId, col)))
                        {
                            yield return Edge(input, consumer.Id, output.Name, LineageRoles.Output, output, hop);
                            next.Add((consumer.Id, column is null ? null : output.Name));
                        }
                    }

                    foreach (var (inputs, role) in new[] { (lineage.FilterOnly, LineageRoles.Filter), (lineage.JoinKeys, LineageRoles.Join) })
                    {
                        foreach (var input in inputs.Where(i => Feeds(i, nodeId, col)))
                        {
                            yield return Edge(input, consumer.Id, null, role, null, hop);
                        }
                    }
                }
            }

            level = next;
        }
    }

    private static bool Feeds(LineageInput input, string nodeId, string? column) =>
        string.Equals(input.Node, nodeId, StringComparison.Ordinal)
        && (column is null || input.Column == "*" || Same(input.Column, column));

    private static LineageEdge Edge(
        LineageInput input, string toNode, string? toColumn, string role, LineageColumn? output, int depth) => new()
    {
        FromNode = input.Node ?? "",
        FromColumn = input.Column,
        ToNode = toNode,
        ToColumn = toColumn,
        Role = role,
        Class = output?.Class,
        Via = output?.Via,
        OpaqueReason = output?.OpaqueReason,
        Depth = depth,
    };

    private static bool Same(string a, string b) => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static int KindRank(ManifestNode node) => node.Kind switch
    {
        "pipeline" => 0,
        "source_load" => 1,
        "sink_write" => 2,
        _ => 3,
    };
}
