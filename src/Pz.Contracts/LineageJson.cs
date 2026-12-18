using System.Text.Json;

namespace Pz.Contracts;

/// <summary>Byte-stable writer of the lineage slice <c>pz lineage --json</c> and <c>pz_lineage</c> return: fixed
/// field order, optional members omitted, no reflection (Native AOT).</summary>
public static class LineageJson
{
    /// <summary>Writes the members of the slice into the object <paramref name="json"/> is inside: the start node
    /// (<c>node</c> as id, <c>name</c>), the optional <c>column</c>, <c>direction</c>, <c>edges</c>, and
    /// <c>nodes</c>: every node an edge names, so a reader maps ids to names without the manifest.</summary>
    public static void WriteMembers(Utf8JsonWriter json, Manifest manifest, LineageSlice slice)
    {
        var byId = manifest.Nodes.ToDictionary(n => n.Id, StringComparer.Ordinal);
        json.WriteString("node", slice.Node);
        if (byId.TryGetValue(slice.Node, out var start))
        {
            json.WriteString("name", LineageGraph.DisplayName(start));
        }

        if (slice.Column is not null)
        {
            json.WriteString("column", slice.Column);
        }

        json.WriteString("direction", slice.Direction);
        json.WriteStartArray("edges");
        foreach (var edge in slice.Edges)
        {
            json.WriteStartObject();
            json.WriteString("fromNode", edge.FromNode);
            json.WriteString("fromColumn", edge.FromColumn);
            json.WriteString("toNode", edge.ToNode);
            if (edge.ToColumn is not null)
            {
                json.WriteString("toColumn", edge.ToColumn);
            }

            json.WriteString("role", edge.Role);
            if (edge.Class is not null)
            {
                json.WriteString("class", edge.Class);
            }

            if (edge.Via is not null)
            {
                json.WriteString("via", edge.Via);
            }

            if (edge.OpaqueReason is not null)
            {
                json.WriteString("opaqueReason", edge.OpaqueReason);
            }

            json.WriteNumber("depth", edge.Depth);
            json.WriteEndObject();
        }

        json.WriteEndArray();

        var ids = slice.Edges.SelectMany(e => new[] { e.FromNode, e.ToNode }).Append(slice.Node)
            .Where(id => id.Length > 0).ToHashSet(StringComparer.Ordinal);
        json.WriteStartArray("nodes");
        foreach (var node in manifest.Nodes.Where(n => ids.Contains(n.Id)))
        {
            json.WriteStartObject();
            json.WriteString("id", node.Id);
            json.WriteString("name", LineageGraph.DisplayName(node));
            json.WriteString("kind", node.Kind);
            json.WriteEndObject();
        }

        json.WriteEndArray();
    }
}
