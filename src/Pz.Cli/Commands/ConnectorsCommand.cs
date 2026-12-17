using Pz.Host;
using System.CommandLine;
using System.Reflection;
using Pz.Connectors.Abstractions;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Mcp;
using Pz.Engine.Execution;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

/// <summary>`pz connectors`: builds the registry exactly like `run`/`plan`
/// (<see cref="PzHost.OpenRegistryAsync"/> -- builtins + restored per lock, drift rules
/// honored; a drifted lock is refused with the same PZ0321 remediation, since this is a read-only
/// reporting verb, not a bypass) and prints one row per registered connector: `name package version
/// tiers capabilities`.</summary>
internal static class ConnectorsCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var command = new Command("connectors", "List every registered connector (builtin + restored) and its capabilities/tiers");
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Json);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption),
            ct,
            parseResult.GetValue(SharedOptions.Json)));
        return command;
    }

    internal static async Task<int> Execute(string projectDir, string? varsJson, CancellationToken ct, bool json = false)
    {
        try
        {
            var result = await new PzHost().ListConnectorsAsync(
                projectDir, varsJson, SharedInputHelpers.PrintAdvisory, ct);
            if (!result.Ok)
            {
                if (json)
                {
                    SharedInputHelpers.WriteJson(CliJson.Errors(result.Errors));
                }
                else
                {
                    SharedInputHelpers.WriteErrors(result.Errors);
                }

                return ExitCodes.ConfigError;
            }

            var entries = result.Value!;
            if (json)
            {
                SharedInputHelpers.WriteJson(ToJson(entries));
                return ExitCodes.Ok;
            }

            Console.WriteLine($"{"name",-14} {"package",-28} {"version",-16} {"tiers",-18} {"sdk",-24} capabilities");
            foreach (var e in entries)
            {
                var tiers = FormatTiers(e.SourceTier, e.SinkTier);
                Console.WriteLine(
                    $"{e.Name,-14} {e.Package,-28} {e.Version,-16} {tiers,-18} {FormatSdk(e.Sdk),-24} {FormatCapabilities(e.Capabilities)}");
            }

            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            // VarOverrides.Parse raised before the host could answer.
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors(ex.Errors));
            }
            else
            {
                SharedInputHelpers.WriteErrors(ex.Errors);
            }

            return ExitCodes.ConfigError;
        }
    }

    /// <summary>The `connectors` envelope: <c>{connectors:[{name, package, version, builtin, sdk,
    /// capabilities:[…], tiers:{source?, sink?}}]}</c>, the same facts as the text table. <c>sdk</c> is
    /// null for a builtin (or a manifest that predates the field); a side the connector is not
    /// registered under is absent from <c>tiers</c>; <c>tiers</c> values are the table's
    /// <c>native+universal</c> / <c>native-only</c> / <c>universal</c> tokens.</summary>
    private static string ToJson(IReadOnlyList<ConnectorListing> rows) =>
        ToolEnvelope.Ok(json =>
        {
            json.WriteStartObject("result");
            json.WriteStartArray("connectors");
            foreach (var row in rows)
            {
                json.WriteStartObject();
                json.WriteString("name", row.Name);
                json.WriteString("package", row.Package);
                json.WriteString("version", row.Version);
                json.WriteBoolean("builtin", row.Builtin);
                if (FormatSdk(row.Sdk) is var sdk && sdk == "-") { json.WriteNull("sdk"); } else { json.WriteString("sdk", sdk); }
                json.WriteStartArray("capabilities");
                foreach (var flag in Enum.GetValues<ConnectorCapabilities>()
                    .Where(f => f != ConnectorCapabilities.None && row.Capabilities.HasFlag(f)))
                {
                    json.WriteStringValue(flag.ToString());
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

            json.WriteEndArray();
            json.WriteEndObject();
        });

    /// <summary>Tiers column: only sides the connector is actually registered under are rendered.</summary>
    private static string FormatTiers(string? sourceTier, string? sinkTier)
    {
        var parts = new List<string>();
        if (sourceTier is not null)
        {
            parts.Add("src:" + sourceTier);
        }

        if (sinkTier is not null)
        {
            parts.Add("snk:" + sinkTier);
        }

        return string.Join(" ", parts);
    }

    /// <summary>"-" for a builtin (no SDK layer at all) or a connector whose manifest predates this
    /// field; "Name Version" otherwise.</summary>
    private static string FormatSdk(ConnectorManifestSdk? sdk) =>
        sdk is { Name.Length: > 0 } ? $"{sdk.Name} {sdk.Version}" : "-";

    private static string FormatCapabilities(ConnectorCapabilities capabilities)
    {
        if (capabilities == ConnectorCapabilities.None)
        {
            return "-";
        }

        var flags = Enum.GetValues<ConnectorCapabilities>()
            .Where(f => f != ConnectorCapabilities.None && capabilities.HasFlag(f))
            .Select(f => f.ToString());
        return string.Join(",", flags);
    }
}
