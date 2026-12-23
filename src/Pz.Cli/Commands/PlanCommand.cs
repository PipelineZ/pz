using Pz.Host;
using System.CommandLine;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;
using Pz.Mcp;
using Pz.Engine.Artifacts;
using Pz.Engine.Dispatch;
using Pz.Engine.Execution;
using Pz.Engine.Planning;
using Pz.Engine.Resilience;
using Pz.PackageManagement.Hosting;

namespace Pz.Cli.Commands;

/// <summary>`pz plan`: shows the per-node <see cref="EdgeStrategy"/> the engine would use (native
/// scan/copy vs. the universal batch path) and why, then persists the same plan `pz run` would
/// compute to <c>.pz/target/plan.json</c> — without executing anything.</summary>
internal static class PlanCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var varsOption = new Option<string?>("--vars") { Description = "JSON object of var overrides" };
        var fullRefreshOption = new Option<bool>("--full-refresh")
        {
            Description = "Plan the effects of `pz run --full-refresh` (stored watermarks and sync state ignored), so the hash to approve matches that run",
        };
        var namesArgument = new Argument<string[]>("names")
        {
            Description = "Flow name(s): filter the printed table to each node plus every ancestor and descendant",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var command = new Command("plan",
            "Show the per-node execution strategy (native scan/copy vs. the universal batch path) " +
            "the engine would use, and why; writes .pz/target/plan.json (always full-project -- " +
            "names/--select/--all filter only the printed rows).");
        command.Arguments.Add(namesArgument);
        command.Options.Add(projectOption);
        command.Options.Add(varsOption);
        command.Options.Add(SharedOptions.Select);
        command.Options.Add(SharedOptions.All);
        command.Options.Add(SharedOptions.NoLockCheck);
        command.Options.Add(SharedOptions.Json);
        command.Options.Add(fullRefreshOption);
        command.Options.Add(SharedOptions.Overlay);
        PolicyArgs.AddTo(command);
        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () =>
        {
            var projectDir = parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory();
            var json = parseResult.GetValue(SharedOptions.Json);
            return SharedInputHelpers.WithOverlayAsync(parseResult.GetValue(SharedOptions.Overlay), projectDir, json, () => Execute(
                projectDir,
                parseResult.GetValue(varsOption),
                parseResult.GetValue(namesArgument) ?? [],
                parseResult.GetValue(SharedOptions.Select),
                parseResult.GetValue(SharedOptions.All),
                parseResult.GetValue(SharedOptions.NoLockCheck),
                ct,
                json,
                parseResult.GetValue(fullRefreshOption)));
        }));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, string? varsJson, string[] names, string? select, bool all,
        bool noLockCheck, CancellationToken ct, bool json = false, bool fullRefresh = false)
    {
        // Under --json nothing is printed but the one envelope: warnings and notes ride it, and only the
        // registry's advisories go to stderr as they happen.
        void Print(HostMessage message)
        {
            switch (message.Kind)
            {
                case HostMessageKind.Advisory:
                    SharedInputHelpers.PrintAdvisory(message);
                    break;
                case HostMessageKind.Warning when !json:
                    SharedInputHelpers.WriteWarnings([message.Warning!]);
                    break;
                case HostMessageKind.Notice when !json:
                    Console.WriteLine($"note: {message.Text}");
                    break;
            }
        }

        int Fail(IEnumerable<PzError> errors, bool fatal)
        {
            if (json)
            {
                SharedInputHelpers.WriteJson(CliJson.Errors([.. errors]));
            }
            else
            {
                SharedInputHelpers.WriteErrors(errors);
            }

            return fatal ? ExitCodes.Fatal : ExitCodes.ConfigError;
        }

        try
        {
            var opened = new PzHost().Open(projectDir, new OpenOptions(
                SharedInputHelpers.ParseVars(varsJson), OnMessage: Print,
                Environment: PolicyArgs.EnvValue, Actor: PolicyArgs.ActorValue));
            if (!opened.Ok)
            {
                return Fail(Pz.Host.DiagnosticMapper.ToErrors(opened.Errors), opened.IsFatal);
            }

            await using var session = opened.Value!;
            var planned = await session.PlanAsync(new PlanOptions(names, select, all, noLockCheck, fullRefresh), ct);
            if (!planned.Ok)
            {
                return Fail(Pz.Host.DiagnosticMapper.ToErrors(planned.Errors), planned.IsFatal);
            }

            var report = planned.Value!;
            var project = report.Project;
            var fullDag = report.FullDag;
            var plan = report.Plan;
            var rows = report.Rows;
            var selection = report.FilteredBySelection;
            var compileNotices = new List<string>(planned.Notices);

            // --json: the envelope carries the same rows the table would (retry/max_concurrency lines are
            // text-only), with the notes and warnings inside it. plan.json is still written.
            if (json)
            {
                if (selection)
                {
                    compileNotices.Add("table filtered by selection; plan.json covers the full project");
                }

                if (plan.MemoryBudget.DuckDbThreadsDisclaimer is { } disclaimer)
                {
                    compileNotices.Add(disclaimer);
                }

                // Unsaved buffers are never written anywhere: an overlay plan is shown, not saved.
                if (!session.IsOverlay)
                {
                    session.WritePlan(report);
                }
                SharedInputHelpers.WriteJson(CliJson.Plan(rows, plan, compileNotices, fullDag.Warnings, report));
                return ExitCodes.Ok;
            }

            // Selection (positional names, --select, or --all) only narrows what
            // this table prints; plan.json (written below regardless) always covers the full project,
            // so make that explicit whenever a selection is active to avoid readers assuming plan.json
            // was itself filtered.
            if (selection)
            {
                Console.WriteLine("note: table filtered by selection; plan.json covers the full project");
            }

            Console.WriteLine($"{"strategy",-13} {"node",-24} {"reason"}");
            foreach (var node in rows)
            {
                Console.WriteLine($"{StrategyName(node.Strategy),-13} {node.Name,-24} {node.Reason}{PushdownSuffix(node)}");
            }

            Console.WriteLine(FormatBudgetLine(plan.MemoryBudget));
            if (session.Policy.HasPolicy)
            {
                // Only a project with a policy.yml gets these lines, so every other project's output is unchanged.
                Console.WriteLine($"effects: {report.EffectsHash} ({session.Policy.Label})");
                foreach (var decision in report.PolicyDecisions)
                {
                    Console.WriteLine($"policy: {decision.Code} {decision.Subject} -- {decision.Rule}; {decision.Next}");
                }
            }

            // The budget line above is a ceiling on what pz+DuckDB may hold, not a promise the workload
            // fits inside duckdb.memory_limit. Printed as its own `note:` line rather than folded into
            // the budget line, whose shape output assertions pin.
            if (plan.MemoryBudget.DuckDbThreadsDisclaimer is { } threadsNote)
            {
                Console.WriteLine($"note: {threadsNote}");
            }

            foreach (var source in project.Connections.OrderBy(s => s.Name, StringComparer.Ordinal))
            {
                if (source.Retry is not null)
                {
                    Console.WriteLine(FormatRetryLine("source", source.Name, null, source.Retry));
                }

                foreach (var dataset in source.Datasets
                    .Where(d => d.Retry is not null).OrderBy(d => d.Name, StringComparer.Ordinal))
                {
                    Console.WriteLine(FormatRetryLine(
                        "source", $"{source.Name}.{dataset.Name}", dataset.Retry, source.Retry));
                }
            }

            // An output's `retry:` is a sink() keyword argument, so
            // the loaded project no longer carries it -- the compiled SinkWrite nodes do. Ordered by
            // "<sink>.<output>", which is exactly the node Name, so the printed order is unchanged.
            var outputRetries = fullDag.Nodes
                .Where(n => n.Kind == NodeKind.SinkWrite)
                .Select(n => (SinkOutputDef)n.Definition!)
                .Where(d => d.Output.Retry is not null)
                .ToLookup(d => d.Sink.Name, StringComparer.Ordinal);

            foreach (var sink in project.Connections.OrderBy(s => s.Name, StringComparer.Ordinal))
            {
                if (sink.Retry is not null)
                {
                    Console.WriteLine(FormatRetryLine("sink", sink.Name, null, sink.Retry));
                }

                foreach (var def in outputRetries[sink.Name]
                    .OrderBy(d => d.Output.Name, StringComparer.Ordinal))
                {
                    Console.WriteLine(FormatRetryLine(
                        "sink", $"{sink.Name}.{def.Output.Name}", def.Output.Retry, sink.Retry));
                }
            }

            foreach (var source in project.Connections.OrderBy(s => s.Name, StringComparer.Ordinal))
            {
                if (source.MaxConcurrency is { } sourceCap)
                {
                    Console.WriteLine(FormatMaxConcurrencyLine("source", source.Name, sourceCap));
                }
            }

            foreach (var sink in project.Connections.OrderBy(s => s.Name, StringComparer.Ordinal))
            {
                if (sink.MaxConcurrency is { } sinkCap)
                {
                    Console.WriteLine(FormatMaxConcurrencyLine("sink", sink.Name, sinkCap));
                }
            }

            // Unsaved buffers are never written anywhere: an overlay plan is shown, not saved.
            if (!session.IsOverlay)
            {
                session.WritePlan(report);
            }
            return ExitCodes.Ok;
        }
        catch (PzValidationException ex)
        {
            return Fail(ex.Errors, ex.IsFatal);
        }
    }

    // Mirrors PlanWriter.StrategyName (internal to Pz.Engine, not visible across assemblies) so the
    // on-screen table uses the exact same strategy names as plan.json.
    /// <summary>Says what this read pushes to the source, so a pushed read is distinguishable from an
    /// unpushed one without watching the network. Counts only — the
    /// predicate's TEXT stays out of console output for the same reason it stays out of plan.json.</summary>
    private static string PushdownSuffix(PlannedNode node)
    {
        if (node.Pushdown is not { } pushdown)
        {
            return string.Empty;
        }

        var parts = new List<string>(2);
        if (pushdown.ColumnsPushed is { } columns)
        {
            parts.Add($"{columns} column{(columns == 1 ? "" : "s")}");
        }

        if (pushdown.PredicatePushed)
        {
            parts.Add("filter");
        }

        return parts.Count > 0 ? $" [pushed: {string.Join(" + ", parts)}]" : string.Empty;
    }

    private static string StrategyName(EdgeStrategy strategy) => strategy switch
    {
        EdgeStrategy.NativeScan => "native_scan",
        EdgeStrategy.NativeCopy => "native_copy",
        EdgeStrategy.Spool => "spool",
        EdgeStrategy.ArrowStream => "arrow_stream",
        EdgeStrategy.DuckSql => "duck_sql",
        _ => throw new ArgumentOutOfRangeException(nameof(strategy), strategy, "unknown strategy"),
    };

    /// <summary>Renders the memory budget the planner already computed
    /// (same instance PlanWriter serializes to plan.json, so the console line and the artifact can
    /// never disagree).</summary>
    private static string FormatBudgetLine(MemoryBudget budget)
    {
        var duckdbPart = budget.DuckDbBytes is { } duckdbBytes
            ? FormatGiB(duckdbBytes)
            : $"unset ({budget.DuckDbDisclaimer})";
        return $"memory budget: ~{FormatGiB(budget.TotalBytes)} " +
            $"(duckdb {duckdbPart} + channels {FormatGiB(budget.ChannelBytes)} + overhead 256MB)";
    }

    private static string FormatGiB(long bytes) => $"{bytes / (1024.0 * 1024 * 1024):0.00} GB";

    /// <summary>One line per source/sink instance AND per dataset/output that DECLARES retry:, showing
    /// the effective (cascaded) policy. Console-only — plan.json is deliberately untouched
    /// (byte-stability).</summary>
    internal static string FormatRetryLine(string kind, string name, RetryDef? nearest, RetryDef? instance)
    {
        var policy = RetryPolicyResolver.Resolve(nearest, instance);
        return $"retry: {kind} {name} max_attempts={policy.MaxAttempts} " +
            $"base_delay={FormatDuration(policy.BaseDelay)} max_delay={FormatDuration(policy.MaxDelay)}";
    }

    /// <summary>One line per source/sink INSTANCE that declares
    /// `max_concurrency:` -- console-only (plan.json untouched, same rationale as
    /// <see cref="FormatRetryLine"/>), mirroring its placement/ordering (sources before sinks, ordinal
    /// name order). Unlike retry, `max_concurrency` is instance-only -- no per-dataset/output override to
    /// cascade -- so there is exactly one candidate line per source/sink, never a nested dataset/output
    /// loop.</summary>
    internal static string FormatMaxConcurrencyLine(string kind, string name, int cap) =>
        $"max_concurrency: {kind} {name} = {cap}";

    /// <summary>Inverse of DurationParser for display: the largest unit that divides the value exactly
    /// (90s stays "90s", never "1.5m" — DurationParser's grammar has no fractions, and these lines
    /// should round-trip as valid config values).</summary>
    internal static string FormatDuration(TimeSpan value)
    {
        var ms = (long)value.TotalMilliseconds;
        if (ms % 86_400_000 == 0 && ms > 0) return $"{ms / 86_400_000}d";
        if (ms % 3_600_000 == 0 && ms > 0) return $"{ms / 3_600_000}h";
        if (ms % 60_000 == 0 && ms > 0) return $"{ms / 60_000}m";
        if (ms % 1_000 == 0 && ms > 0) return $"{ms / 1_000}s";
        return $"{ms}ms";
    }


}
