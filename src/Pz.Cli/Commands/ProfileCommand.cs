using Pz.Core.Validation;
using System.Buffers;
using System.CommandLine;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Pz.Contracts;
using Pz.Host;

namespace Pz.Cli.Commands;

/// <summary>`pz profile &lt;run|latest&gt; &lt;node[.column]&gt;`: a node's data profile as a finished run recorded it
/// (row count, per-column null percentage and, for a <c>profile: full</c> node, min, max, distinct, median and the most
/// frequent values), read from <c>run_results</c> with no DuckDB. <c>--history N</c> adds the same node's earlier runs and
/// the change against the one before. <c>--recompute</c> is the opt-in that computes a fresh full profile from the run's
/// retained staging. With <c>--json</c> stdout is exactly one JSON object.</summary>
internal static class ProfileCommand
{
    public static Command Create()
    {
        var runArgument = new Argument<string>("run") { Description = "A run id (see `pz runs`), or `latest`" };
        var targetArgument = new Argument<string>("node")
        {
            Description = "A source or pipeline node name, or node.column to narrow to one column",
        };
        var historyOption = new Option<int>("--history")
        {
            Description = "Also list the node's profile in this many earlier runs (0-50)",
            DefaultValueFactory = _ => 0,
        };
        var jsonOption = new Option<bool>("--json") { Description = "Print one JSON object instead of a table" };
        var recomputeOption = new Option<bool>("--recompute")
        {
            Description = "Compute a fresh full profile from the run's retained staging.duckdb (scans the table again)",
        };
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };

        var command = new Command("profile", "Show a node's data profile as a run recorded it");
        command.Arguments.Add(runArgument);
        command.Arguments.Add(targetArgument);
        foreach (var option in new Option[] { historyOption, jsonOption, recomputeOption, projectOption })
        {
            command.Options.Add(option);
        }

        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => ExecuteAsync(
            parseResult.GetValue(runArgument)!, parseResult.GetValue(targetArgument)!, parseResult.GetValue(historyOption),
            parseResult.GetValue(jsonOption), parseResult.GetValue(recomputeOption),
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(), ct)));
        return command;
    }

    internal static async Task<int> ExecuteAsync(string run, string target, int history, bool json, bool recompute,
        string projectDir, CancellationToken ct)
    {
        if (history is < 0 or > 50)
        {
            Console.Error.WriteLine($"error {PzErrorCode.UsageInvalid}: --history must be 0-50");
            return ExitCodes.ConfigError;
        }

        if (!SharedInputHelpers.ProjectYmlExists("profile", projectDir) ||
            !SharedInputHelpers.TryResolveStateBackends(projectDir, TimeProvider.System, out var backends, json))
        {
            return ExitCodes.ConfigError;
        }

        // The last dot separates a column: node names are identifiers and never contain one.
        var dot = target.LastIndexOf('.');
        var node = dot > 0 ? target[..dot] : target;
        var column = dot > 0 ? target[(dot + 1)..] : null;

        // policy.yml's hide_columns apply to a profile as to a preview: a hidden column's min, max and top values stay out.
        var host = new PzHost();
        var policy = host.ResolvePolicy(projectDir, PolicyArgs.EnvValue, PolicyArgs.ActorValue);
        if (!policy.Ok)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(Envelope.Errors(policy.Errors));
            }

            SharedInputHelpers.WriteErrors(policy.Errors);
            return ExitCodes.ConfigError;
        }

        // Masked for the actor the policy resolved (PZ_ACTOR=agent): an agent sees no pii values.
        var actor = policy.Value!.Actor == Pz.Core.Policy.PolicyActor.Agent
            ? Pz.Engine.Preview.ActorKind.Ai
            : Pz.Engine.Preview.ActorKind.Human;
        var (marks, nodes) = await host.CurrentMarksAsync(projectDir, actor).ConfigureAwait(false);
        var result = await host.ReadProfileAsync(backends.Artifacts,
            new ProfileQuery(run, node, column, history, recompute,
                RunDir: run == "latest" ? LatestRunDir(backends.Artifacts, projectDir) : Path.Combine(projectDir, ".pz", "runs", run))
            {
                Policy = policy.Value,
                // A column marked redact since the run is withheld too; a project that does not compile now, or a node
                // no longer in it, is shown with counts only.
                Withhold = marks,
                CountsOnly = marks is null,
                CurrentNodes = nodes,
                RecordedMarksFor = actor,
            },
            ct);
        if (result.Value is not { } report)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(Envelope.Errors(result.Errors));
            }

            SharedInputHelpers.WriteErrors(result.Errors);

            return ExitCodes.ConfigError;
        }

        if (json)
        {
            Console.Out.Write(ToJson(report) + "\n");
        }
        else
        {
            Console.Out.Write(ToTable(report));
        }

        return ExitCodes.Ok;
    }

    private static string? LatestRunDir(Pz.Engine.Artifacts.IRunArtifactStore store, string projectDir) =>
        store.ReadLatest() is { } latest ? Path.Combine(projectDir, ".pz", "runs", latest.RunId) : null;

    internal static string ToJson(ProfileReport report)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var json = new Utf8JsonWriter(buffer))
        {
            json.WriteStartObject();
            ProfileReportJson.WriteFields(json, report);
            json.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    internal static string ToTable(ProfileReport report)
    {
        var profile = report.Profile;
        var text = new StringBuilder();
        text.Append(CultureInfo.InvariantCulture,
            $"{report.Node} in run {report.RunId}: {profile.Mode} profile, {profile.Status}");
        if (profile.Reason is { } reason) { text.Append($" ({reason})"); }
        if (profile.RowCount is { } rows) { text.Append(CultureInfo.InvariantCulture, $", {rows} rows"); }
        if (profile.Sampled == true) { text.Append(", statistics over a row sample"); }
        text.Append(CultureInfo.InvariantCulture, $", {profile.DurationMs}ms{(report.Recomputed ? " (recomputed)" : "")}\n");
        if (report.CountsOnly)
        {
            text.Append("cell values (min, max, median, frequent values) are not shown: this run has redacted columns\n");
        }

        if (profile.Columns.Count > 0)
        {
            text.Append(CultureInfo.InvariantCulture,
                $"{"COLUMN",-24} {"TYPE",-18} {"NULL%",7} {"DISTINCT",9}  RANGE / TOP VALUES\n");
            foreach (var c in profile.Columns)
            {
                var pct = c.NullPct is { } p ? p.ToString("0.##", CultureInfo.InvariantCulture) : "-";
                var distinct = c.ApproxDistinct is { } d ? d.ToString(CultureInfo.InvariantCulture) : "-";
                text.Append(CultureInfo.InvariantCulture, $"{c.Name,-24} {c.Type,-18} {pct,7} {distinct,9}  {Describe(c)}\n");
            }
        }

        if (report.History.Count > 0)
        {
            text.Append("history (newest first):\n");
            foreach (var point in report.History)
            {
                var nulls = point.NullPct is { } p ? $", null {p.ToString("0.##", CultureInfo.InvariantCulture)}%" : "";
                text.Append(CultureInfo.InvariantCulture,
                    $"  {point.RunId}  {point.StartedAt ?? "-"}  {point.RowCount?.ToString(CultureInfo.InvariantCulture) ?? "-"} rows{nulls}\n");
            }
        }

        if (report.Delta is { RowCountRatio: { } ratio })
        {
            text.Append(CultureInfo.InvariantCulture, $"rows vs the previous run: x{ratio:0.###}\n");
        }

        return text.ToString();
    }

    private static string Describe(NodeProfileColumn c)
    {
        if (c.Withheld is not null)
        {
            return $"({c.Withheld}: values withheld)";
        }

        var range = c.Min is null && c.Max is null ? "" : $"{c.Min ?? "-"} .. {c.Max ?? "-"}";
        var top = c.TopK is { Count: > 0 } values
            ? "  top: " + string.Join(", ", values.Select(v => $"{v.Value} ({v.Count})"))
            : "";
        return range + top;
    }
}
