using Pz.Connectors.Abstractions;
using Pz.Contracts;
using Pz.Core.Dag;
using Pz.Core.Model;
using Pz.DuckDb;
using Pz.Engine.Artifacts;
using Pz.Engine.Execution;
using Pz.Engine.Planning;
using Pz.Engine.Preview;
using Pz.Engine.State;
using Pz.Host.Policy;

namespace Pz.Host;

/// <summary>What the report is built from. <see cref="RealDag"/> is the DAG as the project declared it (before cdc
/// datasets were read as snapshots and before the sinks were redirected), so every effect names the real target and
/// the real strategy; <see cref="Results"/> are the sandbox run's node results.</summary>
internal sealed record ChangeReportInputs(
    string RunId, string ProjectName, CompiledDag RealDag, IReadOnlyList<NodeResult> Results, IDuckSession Duck,
    ConnectorRegistry Registry, ExecutionPlan Plan, StateStores State, long Slice, bool Samples, bool ForceUniversal,
    DateTimeOffset At, PolicyScope? Policy = null, ActorKind Actor = ActorKind.Human, ProjectMarks? Marks = null);

/// <summary>Builds the change report of a sandbox run: what the real run would write, advance and record, observed
/// from the sandbox run's own results and staging. It reads, never writes: state is consulted through the read side
/// and the real sinks are not opened (their strategy is read from static capabilities).</summary>
internal static class ChangeReportBuilder
{
    private const int SampleRows = 20;

    /// <param name="compare">What <see cref="SandboxCompare"/> read of the real targets, when the run compared: their
    /// row counts (put in the report) and their columns (the schema diff's preferred baseline).</param>
    internal static async Task<ChangeReport> BuildAsync(
        ChangeReportInputs input, CompareOutcome? compare, CancellationToken ct)
    {
        var results = input.Results.ToDictionary(r => r.Id);
        // An agent reads the report (pz_run's envelope, change_report.json): while the project marks or hides anything
        // it gets counts only, as everywhere else an agent reads a check or a watermark (pz_state).
        var agentCountsOnly = input.Actor == ActorKind.Ai
            && (input.Marks is not { All.Count: 0 } || PolicyData.HiddenForAnyActor(input.Policy).Count > 0);
        var sinks = input.RealDag.Nodes.Where(n => n.Definition is SinkOutputDef)
            .OrderBy(n => ((SinkOutputDef)n.Definition).Sink.Name, StringComparer.Ordinal)
            .ThenBy(n => ((SinkOutputDef)n.Definition).Output.Name, StringComparer.Ordinal)
            .ToList();
        var sources = input.RealDag.Nodes.Where(n => n.Definition is SourceDatasetDef)
            .OrderBy(n => SourceName((SourceDatasetDef)n.Definition), StringComparer.Ordinal)
            .ToList();
        var runDir = $".pz/{RunPaths.SandboxRoot}/{input.RunId}";

        var sinkEffects = new List<ChangeSinkEffect>();
        var sinkSchemas = new List<ChangeSinkSchema>();
        var samples = new List<ChangeSample>();
        var edges = new List<ChangePlanEdge>();
        foreach (var node in sinks)
        {
            var def = (SinkOutputDef)node.Definition;
            results.TryGetValue(node.Id, out var result);
            var succeeded = result is { Status: NodeStatus.Success };
            var merging = string.Equals(def.Output.Mode, "merge", StringComparison.Ordinal);
            sinkEffects.Add(new ChangeSinkEffect
            {
                Name = node.Name,
                Output = def.Output.Name,
                Connection = def.Sink.Name,
                Connector = def.Sink.Connector,
                RealTarget = RealTarget(def),
                Strategy = def.Output.Mode,
                ReplacesTarget = string.Equals(def.Output.Mode, "replace", StringComparison.Ordinal),
                MergeKeys = merging ? def.Output.Keys : [],
                Duplicates = def.Output.Duplicates,
                RowsWouldWrite = succeeded ? result!.RowsMoved : null,
                Sliced = true,
                SandboxPath = $"{runDir}/{SandboxRun.DatabaseFile}#{SandboxRun.TableName(def)}",
                Status = StatusName(result),
            });

            var relation = StagingNames.ForSinkInput(def.Output.Input);
            var columns = await DescribeAsync(input.Duck, relation, ct).ConfigureAwait(false);
            sinkSchemas.Add(SchemaOf(def, columns, input.State.SinkSchemas,
                compare?.RealColumns.GetValueOrDefault(SinkSchemaStore.Key(def.Sink.Name, def.Output.Name))));
            if (input.Samples && succeeded && columns.Count > 0)
            {
                samples.Add(await SampleAsync(input, def, relation, ct).ConfigureAwait(false));
            }

            edges.Add(new ChangePlanEdge
            {
                Node = node.Name,
                RealStrategy = RealStrategy(input.Registry, def),
                SandboxStrategy = StrategyName(input.Plan.StrategyFor(node.Id)),
                ReasonCode = "static_capabilities",
            });
        }

        var sourceEffects = new List<ChangeSourceEffect>();
        var stateOps = new List<ChangeStateOp>();
        var cdcSources = new List<string>();
        foreach (var node in sources)
        {
            var def = (SourceDatasetDef)node.Definition;
            var name = SourceName(def);
            results.TryGetValue(node.Id, out var result);
            var mode = def.Dataset.SyncMode;
            var shape = mode?.Mode == SyncMode.Cdc ? "cdc_as_snapshot" : mode?.Incremental is not null ? "incremental" : "full";
            ChangeWatermark? watermark = null;
            if (mode?.Incremental is { } incremental)
            {
                var key = WatermarkStore.Key(def.Source.Name, def.Dataset.Name);
                var candidate = result?.WatermarkCandidate;
                var column = candidate?.Cursor ?? incremental.Cursor;
                // A cursor value is a row value: withheld for a marked or hidden cursor column, as in run_results.json.
                var withheld = agentCountsOnly
                    || (input.Marks?.All.Contains(column, StringComparer.OrdinalIgnoreCase) ?? true)
                    || (result?.WatermarkWithheld ?? false)
                    || (PolicyData.HiddenForAnyActor(input.Policy) is { Count: > 0 } hide
                        && ColumnHiding.IsHidden(hide, [node.Name, node.Label], column));
                watermark = new ChangeWatermark
                {
                    Column = column,
                    From = withheld ? null : input.State.Watermarks.Get(key)?.Value,
                    To = withheld ? null : candidate?.Value,
                    Sliced = true,
                    Withheld = withheld ? DataFactsJson.WithheldMarked : null,
                };
                stateOps.Add(new ChangeStateOp { Op = "watermark_advance", Target = key, WouldApply = candidate is not null });
            }

            if (mode?.Mode == SyncMode.Cdc)
            {
                var key = WatermarkStore.Key(def.Source.Name, def.Dataset.Name);
                cdcSources.Add(name);
                stateOps.Add(new ChangeStateOp { Op = "sync_advance", Target = key, WouldApply = true });
            }

            if (result?.Observed is not null &&
                input.State.Schemas.Get(SchemaBaselineStore.Key(def.Source.Name, def.Dataset.Name)) is null)
            {
                stateOps.Add(new ChangeStateOp
                {
                    Op = "baseline_record",
                    Target = SchemaBaselineStore.Key(def.Source.Name, def.Dataset.Name),
                    WouldApply = true,
                });
            }

            sourceEffects.Add(new ChangeSourceEffect
            {
                Name = name,
                Connection = def.Source.Name,
                ReadShape = shape,
                RowsLanded = result is { Status: NodeStatus.Success } ? result.RowsMoved : 0,
                Watermark = watermark,
                SyncState = mode?.Mode == SyncMode.Cdc ? "untouched" : null,
            });

            var strategy = StrategyName(input.Plan.StrategyFor(node.Id));
            edges.Add(new ChangePlanEdge
            {
                Node = name,
                RealStrategy = strategy,
                SandboxStrategy = strategy,
                ReasonCode = strategy == "native_scan" ? "slice_native_limit" : "slice_read_stopped",
            });
        }

        var checks = input.RealDag.Nodes.Where(n => n.Kind == NodeKind.Check)
            .OrderBy(n => n.Name, StringComparer.Ordinal)
            .Select(n =>
            {
                results.TryGetValue(n.Id, out var r);
                return new ChangeCheck
                {
                    Name = n.Name,
                    Status = r?.Status switch
                    {
                        NodeStatus.Success => "passed",
                        NodeStatus.Failed => "failed",
                        _ => "skipped",
                    },
                    Message = r?.Error?.Message is { } message
                        ? Pz.Engine.Checks.DataFactsMask.CheckMessage(message, r.CheckObserved, agentCountsOnly)
                        : null,
                };
            })
            .ToList();

        var notes = new List<string>
        {
            $"Counts, samples and schemas describe a slice of at most {input.Slice} row(s) per source; a join or " +
            "aggregation over sliced inputs can return fewer rows than a full run would.",
            "Sources are read for real (egress, source load and API quota included); only writes and state are sandboxed.",
            "The sandbox sink is DuckDB: a real sink's own type mapping is not applied to the columns shown.",
        };
        if (cdcSources.Count > 0)
        {
            notes.Add($"cdc datasets read as snapshots: {string.Join(", ", cdcSources)}.");
        }

        var warnings = new List<ChangePlanWarning>();
        if (input.ForceUniversal)
        {
            warnings.Add(new ChangePlanWarning
            {
                Code = "force_universal_ignored",
                Text = "engine.force_universal is set, but the sandbox sink is native-only: sources were planned " +
                    "without it.",
            });
        }

        return new ChangeReport
        {
            RunId = input.RunId,
            Project = input.ProjectName,
            GeneratedAt = ArtifactTimestamp.Render(input.At.UtcDateTime),
            Slice = input.Slice,
            Effects = new ChangeEffects
            {
                Sinks = sinkEffects,
                Sources = sourceEffects,
                StateOps = [.. stateOps.OrderBy(o => o.Op, StringComparer.Ordinal).ThenBy(o => o.Target, StringComparer.Ordinal)],
                HashInputs = [.. EffectCalculator.Items(input.RealDag.Nodes)],
            },
            Schema = new ChangeSchema { Sinks = sinkSchemas },
            Data = new ChangeData
            {
                Checks = checks,
                Samples = input.Samples ? samples : null,
                Notes = notes,
            },
            Plan = new ChangePlan
            {
                Edges = [.. edges.OrderBy(e => e.Node, StringComparer.Ordinal)],
                MemoryBudgetBytes = input.Plan.MemoryBudget.TotalBytes,
                Warnings = warnings,
            },
            Compare = compare?.Compare,
            Summary = ChangeSummaryBuilder.Build(sinkSchemas, sinkEffects, compare?.Compare),
        };
    }

    private static string SourceName(SourceDatasetDef def) => $"{def.Source.Name}.{def.Dataset.Name}";

    private static string StatusName(NodeResult? result) => result?.Status switch
    {
        NodeStatus.Success => "success",
        NodeStatus.Failed => "failed",
        _ => "skipped",
    };

    /// <summary>The connector, connection and entity (and the declared path), never a connection value.</summary>
    private static string RealTarget(SinkOutputDef def)
    {
        var target = $"{def.Sink.Connector}:{def.Sink.Name}/{def.Output.Name}";
        return def.Output.Options.TryGetValue("path", out var path) && path is string text && text.Length > 0
            ? $"{target} path={text}"
            : target;
    }

    /// <summary>Read from the real connector's static capabilities: the real sink is never opened by a sandbox.</summary>
    private static string RealStrategy(ConnectorRegistry registry, SinkOutputDef def) =>
        registry.TryGetSink(def.Sink.Connector, out var connector) &&
        connector.Capabilities.HasFlag(ConnectorCapabilities.NativeCopy)
            ? "native_copy"
            : "arrow_stream";

    private static string StrategyName(EdgeStrategy strategy) => strategy switch
    {
        EdgeStrategy.NativeScan => "native_scan",
        EdgeStrategy.NativeCopy => "native_copy",
        EdgeStrategy.Spool => "spool",
        EdgeStrategy.ArrowStream => "arrow_stream",
        _ => "duck_sql",
    };

    private static async Task<IReadOnlyList<(string Name, string Type)>> DescribeAsync(
        IDuckSession duck, string relation, CancellationToken ct)
    {
        try
        {
            return await StagedColumns.DescribeAsync(duck, relation, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The feeding pipeline never ran (a failed or skipped upstream): there is nothing to describe.
            return [];
        }
    }

    /// <summary>The diff's baseline, best first: the real target's own columns (read by <c>--compare</c>), else the
    /// columns the last real run recorded, else none.</summary>
    private static ChangeSinkSchema SchemaOf(
        SinkOutputDef def, IReadOnlyList<(string Name, string Type)> columns, SinkSchemaStore? recorded,
        IReadOnlyList<(string Name, string Type)>? realTarget)
    {
        var observed = columns.Select(c => new NodeColumn { Name = c.Name, Type = c.Type }).ToList();
        var baselineKind = "none";
        IReadOnlyList<(string Name, string Type)>? baseline = null;
        if (columns.Count > 0)
        {
            if (realTarget is { Count: > 0 })
            {
                baselineKind = "real_target";
                baseline = realTarget;
            }
            else if (recorded?.Get(SinkSchemaStore.Key(def.Sink.Name, def.Output.Name)) is { } last)
            {
                baselineKind = "last_run";
                baseline = [.. last.Columns.Select(c => (c.Name, c.Type))];
            }
        }

        ChangeSchemaDiff? diff = null;
        if (baseline is not null)
        {
            var before = baseline.ToDictionary(c => c.Name, c => c.Type, StringComparer.Ordinal);
            var after = columns.ToDictionary(c => c.Name, c => c.Type, StringComparer.Ordinal);
            diff = new ChangeSchemaDiff
            {
                Added = [.. after.Keys.Where(k => !before.ContainsKey(k)).Order(StringComparer.Ordinal)],
                Removed = [.. before.Keys.Where(k => !after.ContainsKey(k)).Order(StringComparer.Ordinal)],
                TypeChanged = [.. after
                    .Where(kv => before.TryGetValue(kv.Key, out var type) && !string.Equals(type, kv.Value, StringComparison.Ordinal))
                    .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                    .Select(kv => new ChangeTypeChange { Name = kv.Key, From = before[kv.Key], To = kv.Value })],
            };
        }

        return new ChangeSinkSchema
        {
            Output = def.Output.Name,
            Connection = def.Sink.Name,
            Columns = observed,
            Baseline = baselineKind,
            Diff = diff,
        };
    }

    private static async Task<ChangeSample> SampleAsync(
        ChangeReportInputs input, SinkOutputDef def, string relation, CancellationToken ct)
    {
        var feeding = input.RealDag.Nodes
            .FirstOrDefault(n => n.Definition is PipelineDef p && string.Equals(p.Name, def.Output.Input, StringComparison.Ordinal));
        // The report is saved and read later by anyone, whoever started the run: the strictest reader's marks apply,
        // the project-wide redact and pii marks and the input's own.
        IReadOnlyList<string> marks =
            [.. (input.Marks?.All ?? []), .. feeding is null ? [] : PreviewTarget.MarksOf(feeding, ActorKind.Ai)];
        // A hide rule may name the input by its pipeline name or its canonical name.
        IReadOnlyCollection<string> names = feeding?.Label is { } label ? [def.Output.Input, label] : [def.Output.Input];
        // An input that is no pipeline of the DAG has no known marks: every column is withheld rather than none.
        // The report is saved and read later by anyone: every environment's hide rules for both actors apply.
        IReadOnlyList<string>? hide = feeding is null ? ["*"] : PolicyData.HiddenForAnyActor(input.Policy);
        var (columns, rows) = await PreviewSampler
            .SampleAsync(input.Duck, relation, marks, PolicyData.Limit(input.Policy, SampleRows), ct,
                hide, names).ConfigureAwait(false);
        return new ChangeSample
        {
            Output = def.Output.Name,
            Columns = [.. columns.Select(c => c.Name)],
            Rows = ChangeSample.CellsToJson(rows),
            Redacted = [.. columns.Where(c => c.Redacted).Select(c => c.Name)],
        };
    }
}
