using System.Text.Json;

namespace Pz.Contracts;

/// <summary>The connector SDK a package was built with.</summary>
public sealed record ConnectorSdk(string Name, string Version);

/// <summary>One connector as the registry knows it: what <c>pz connectors --json</c> lists.
/// <see cref="SourceTier"/>/<see cref="SinkTier"/> are the <c>native+universal</c>, <c>native-only</c> or
/// <c>universal</c> tokens, null for a side the connector is not registered under; <see cref="Sdk"/> is null for a
/// builtin or a manifest that predates the field. <see cref="Capabilities"/> names each capability flag the
/// connector declares, in the ABI's declaration order.</summary>
public sealed record ConnectorListing(
    string Name, string Package, string Version, bool Builtin, ConnectorSdk? Sdk,
    string? SourceTier, string? SinkTier, IReadOnlyList<string> Capabilities);

/// <summary>The one wire form of a <see cref="ConnectorListing"/>: <c>{name, package, version, builtin, sdk,
/// capabilities:[…], tiers:{source?, sink?}}</c>. <c>sdk</c> is the text <c>"&lt;name&gt; &lt;version&gt;"</c>, or
/// null.</summary>
public static class ConnectorListingJson
{
    /// <summary>Writes the <c>connectors</c> array into the open <c>result</c> object.</summary>
    public static void WriteConnectors(Utf8JsonWriter json, IReadOnlyList<ConnectorListing> rows)
    {
        json.WriteStartArray("connectors");
        foreach (var row in rows)
        {
            WriteRow(json, row);
        }

        json.WriteEndArray();
    }

    public static void WriteRow(Utf8JsonWriter json, ConnectorListing row)
    {
        json.WriteStartObject();
        json.WriteString("name", row.Name);
        json.WriteString("package", row.Package);
        json.WriteString("version", row.Version);
        json.WriteBoolean("builtin", row.Builtin);
        if (row.Sdk is { Name.Length: > 0 } sdk)
        {
            json.WriteString("sdk", $"{sdk.Name} {sdk.Version}");
        }
        else
        {
            json.WriteNull("sdk");
        }

        json.WriteStartArray("capabilities");
        foreach (var flag in row.Capabilities)
        {
            json.WriteStringValue(flag);
        }

        json.WriteEndArray();
        json.WriteStartObject("tiers");
        if (row.SourceTier is not null)
        {
            json.WriteString("source", row.SourceTier);
        }

        if (row.SinkTier is not null)
        {
            json.WriteString("sink", row.SinkTier);
        }

        json.WriteEndObject();
        json.WriteEndObject();
    }

    /// <summary>Reads the listing out of a <c>pz connectors --json</c> envelope (or a bare <c>result</c>
    /// object).</summary>
    public static IReadOnlyList<ConnectorListing> Read(ReadOnlySpan<byte> utf8Json)
    {
        using var document = JsonDocument.Parse(utf8Json.ToArray());
        var root = document.RootElement;
        if (root.TryGetProperty("result", out var result))
        {
            root = result;
        }

        var rows = new List<ConnectorListing>();
        if (!root.TryGetProperty("connectors", out var connectors) || connectors.ValueKind != JsonValueKind.Array)
        {
            return rows;
        }

        foreach (var c in connectors.EnumerateArray())
        {
            ConnectorSdk? sdk = null;
            if (c.TryGetProperty("sdk", out var sdkEl) && sdkEl.ValueKind == JsonValueKind.String
                && sdkEl.GetString() is { Length: > 0 } sdkText)
            {
                var space = sdkText.IndexOf(' ');
                sdk = space < 0 ? new ConnectorSdk(sdkText, "") : new ConnectorSdk(sdkText[..space], sdkText[(space + 1)..]);
            }

            string? source = null;
            string? sink = null;
            if (c.TryGetProperty("tiers", out var tiers) && tiers.ValueKind == JsonValueKind.Object)
            {
                source = tiers.TryGetProperty("source", out var s) ? s.GetString() : null;
                sink = tiers.TryGetProperty("sink", out var k) ? k.GetString() : null;
            }

            var capabilities = new List<string>();
            if (c.TryGetProperty("capabilities", out var caps) && caps.ValueKind == JsonValueKind.Array)
            {
                capabilities.AddRange(caps.EnumerateArray().Select(e => e.GetString() ?? ""));
            }

            rows.Add(new ConnectorListing(
                c.GetProperty("name").GetString() ?? "",
                c.TryGetProperty("package", out var p) ? p.GetString() ?? "" : "",
                c.TryGetProperty("version", out var v) ? v.GetString() ?? "" : "",
                c.TryGetProperty("builtin", out var b) && b.ValueKind == JsonValueKind.True,
                sdk, source, sink, capabilities));
        }

        return rows;
    }
}
