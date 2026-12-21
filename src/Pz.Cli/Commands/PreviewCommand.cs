using Pz.Host;
using System.CommandLine;
using System.Globalization;
using System.Text.RegularExpressions;
using Pz.Core.Validation;
using Pz.Engine.Preview;

namespace Pz.Cli.Commands;

internal sealed record PreviewArgs(string Node, string? RunId, string? RunDir, bool Fresh, int Limit, int? Slice,
    bool Json, string ProjectDir, string? VarsJson);

/// <summary>`pz preview &lt;node&gt;`: a small, redacted sample of a source or pipeline, read from a finished
/// run's staging (<c>--run</c>/<c>--run-dir</c>) or computed fresh (<c>--fresh</c>). With <c>--json</c>
/// stdout is exactly one JSON object, the contract PipelineX parses; everything else goes to stderr.</summary>
internal static partial class PreviewCommand
{
    internal const int DefaultLimit = PreviewLimits.DefaultLimit;
    internal const int MaxLimit = PreviewLimits.MaxLimit;
    internal const int DefaultSlice = PreviewLimits.DefaultSlice;
    internal const int MaxSlice = PreviewLimits.MaxSlice;

    [GeneratedRegex("^[A-Za-z0-9._-]+$")]
    private static partial Regex PlainRunId();

    public static Command Create()
    {
        var nodeArgument = new Argument<string>("node") { Description = "Source or pipeline node name (see `pz ls`)" };
        var runOption = new Option<string?>("--run") { Description = "Read a finished run's staging: .pz/runs/<id>" };
        var runDirOption = new Option<string?>("--run-dir")
        {
            Description = "Read a run directory directly; needs no project files",
        };
        var freshOption = new Option<bool>("--fresh")
        {
            Description = "Compute the node now from a slice of each source; never sinks, never state",
        };
        var limitOption = new Option<int>("--limit")
        {
            Description = $"Rows to show, 1-{MaxLimit}",
            DefaultValueFactory = _ => DefaultLimit,
        };
        var sliceOption = new Option<int?>("--slice")
        {
            Description = $"With --fresh: rows read per source, 1-{MaxSlice} (default {DefaultSlice})",
        };
        var jsonOption = new Option<bool>("--json") { Description = "Print one JSON object instead of a table" };
        var projectOption = new Option<string?>("--project")
        {
            Description = "Project directory (default: current directory)",
        };
        var varsOption = new Option<string?>("--vars") { Description = "With --fresh: JSON object of var overrides" };

        var command = new Command("preview", "Show a sample of a source or pipeline, from a run or fresh");
        command.Arguments.Add(nodeArgument);
        foreach (var option in new Option[]
                 {
                     runOption, runDirOption, freshOption, limitOption, sliceOption, jsonOption, projectOption, varsOption,
                 })
        {
            command.Options.Add(option);
        }

        PolicyArgs.AddTo(command);

        command.SetAction((parseResult, ct) => PolicyArgs.With(parseResult, () => Execute(new PreviewArgs(
            parseResult.GetValue(nodeArgument)!,
            parseResult.GetValue(runOption),
            parseResult.GetValue(runDirOption),
            parseResult.GetValue(freshOption),
            parseResult.GetValue(limitOption),
            parseResult.GetValue(sliceOption),
            parseResult.GetValue(jsonOption),
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(varsOption)), ct)));

        return command;
    }

    internal static async Task<int> Execute(PreviewArgs args, CancellationToken ct)
    {
        if (ValidateOptions(args) is { } invalid)
        {
            return Fail(args, invalid, ExitCodes.ConfigError);
        }

        try
        {
            var host = new PzHost();

            // The policy, the marks and the actor always come from the project that owns the data read: a run named
            // by id belongs to --project; a run directory under some project's .pz/runs (symlinks resolved) belongs to
            // that project, and --project naming a different project is refused rather than lending its policy.
            var owner = args.RunDir is null ? args.ProjectDir : OwningProject(args.RunDir);
            if (args.RunDir is not null && owner is not null
                && File.Exists(Path.Combine(args.ProjectDir, "project.yml"))
                && !string.Equals(RealPath(args.ProjectDir), owner, StringComparison.Ordinal))
            {
                return Fail(args, new PzError(PzErrorCode.PreviewUnavailable,
                    $"pz preview: the run directory belongs to project {owner}, not to --project {Path.GetFullPath(args.ProjectDir)}.",
                    null, null, $"pass --project {owner}, or leave --project out"), ExitCodes.ConfigError);
            }

            var policy = host.ResolvePolicy(owner ?? args.ProjectDir, PolicyArgs.EnvValue, PolicyArgs.ActorValue);
            if (!policy.Ok)
            {
                return Fail(args, Pz.Host.DiagnosticMapper.ToError(policy.Errors[0]), ExitCodes.ConfigError);
            }

            // The actor the policy resolved (PZ_ACTOR=agent, --actor agent) is the one masked for: an agent sees no pii.
            var actor = policy.Value!.Actor == Pz.Core.Policy.PolicyActor.Agent
                ? Pz.Engine.Preview.ActorKind.Ai
                : Pz.Engine.Preview.ActorKind.Human;

            // A run is also masked by what its project marks now, anywhere in it: a run named by id belongs to
            // --project, and a run directory that lies under some project's .pz/runs (symlinks resolved) belongs to
            // that project. Marks that cannot be worked out (the project does not compile now) refuse the preview, and
            // an agent is refused a run directory with no project to settle them: never shown unmasked.
            IReadOnlyList<string>? currentMarks = null;
            if (!args.Fresh)
            {
                if (owner is not null && File.Exists(Path.Combine(owner, "project.yml")))
                {
                    currentMarks = (await host.CurrentMarksAsync(owner, actor)).Marks;
                    if (currentMarks is null)
                    {
                        return Fail(args, MarksUnknown("the project does not compile now"), ExitCodes.ConfigError);
                    }
                }
                else if (actor == Pz.Engine.Preview.ActorKind.Ai)
                {
                    return Fail(args, MarksUnknown("the run has no project to settle them"), ExitCodes.ConfigError);
                }
            }

            var outcome = args.Fresh
                ? await host.PreviewFreshAsync(new PreviewFreshRequest(
                    args.ProjectDir, args.Node, args.Limit, args.Slice ?? DefaultSlice, args.VarsJson,
                    message => Console.Error.WriteLine($"note: {message}"), SharedInputHelpers.PrintAdvisory)
                    { Policy = policy.Value, Actor = actor }, ct)
                : await host.PreviewRunAsync(
                    args.RunDir ?? Path.Combine(args.ProjectDir, ".pz", "runs", args.RunId!),
                    args.RunId, args.Node, args.Limit, actor, ct, policy.Value, currentMarks);
            if (!outcome.Ok)
            {
                return Fail(args, Pz.Host.DiagnosticMapper.ToError(outcome.Errors[0]),
                    outcome.NodeFailed ? ExitCodes.NodeFailures : outcome.IsFatal ? ExitCodes.Fatal : ExitCodes.ConfigError);
            }

            var result = outcome.Value!;
            Console.Out.Write(args.Json ? PreviewOutput.ToJson(result) + "\n" : PreviewOutput.ToTable(result));
            return ExitCodes.Ok;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var error = EngineFailureMapper.TryMap(ex) ?? new PzError(PzErrorCode.UnexpectedEngineFailure,
                $"pz preview failed: {ex.Message}", null, null, null);
            return Fail(args, error, ExitCodes.Fatal);
        }
    }

    /// <summary>The option rules; every break is PZ0539 naming the rule.</summary>
    internal static PzError? ValidateOptions(PreviewArgs args)
    {
        var modes = (args.RunId is null ? 0 : 1) + (args.RunDir is null ? 0 : 1) + (args.Fresh ? 1 : 0);
        if (modes != 1)
        {
            return Options("give exactly one of --run <id>, --run-dir <path>, --fresh");
        }

        if (args.Limit is < 1 or > MaxLimit)
        {
            return Options($"--limit must be 1-{MaxLimit} (got {args.Limit.ToString(CultureInfo.InvariantCulture)})");
        }

        if (args.Slice is { } slice)
        {
            if (!args.Fresh)
            {
                return Options("--slice applies only with --fresh");
            }

            if (slice is < 1 or > MaxSlice)
            {
                return Options($"--slice must be 1-{MaxSlice} (got {slice.ToString(CultureInfo.InvariantCulture)})");
            }
        }

        if (args.VarsJson is not null && !args.Fresh)
        {
            return Options("--vars applies only with --fresh; a run's values are already in its staging");
        }

        if (args.RunId is { } runId && (!PlainRunId().IsMatch(runId) || runId is "." or ".."))
        {
            return Options($"--run takes a run id, a plain directory name under .pz/runs (got '{runId}')");
        }

        return null;
    }

    private static PzError Options(string rule) =>
        new(PzErrorCode.PreviewOptionsInvalid, $"pz preview: {rule}.", null, null, "see `pz preview --help`");

    private static PzError MarksUnknown(string why) => new(PzErrorCode.PreviewUnavailable,
        $"pz preview: which columns are marked redact or pii cannot be settled: {why}.",
        null, null, "fix the project so it compiles, then preview the run again");

    /// <summary>
    /// The project that owns a run directory: the directory, with every symlink resolved, sits at
    /// <c>&lt;project&gt;/.pz/runs/&lt;run&gt;</c> (or deeper). Null when it lies under no project's run store.
    /// </summary>
    internal static string? OwningProject(string runDir)
    {
        var dir = new DirectoryInfo(RealPath(runDir));
        for (; dir?.Parent?.Parent is { } grand; dir = dir.Parent)
        {
            if (dir.Parent.Name == "runs" && grand.Name == ".pz" && grand.Parent is { } project
                && File.Exists(Path.Combine(project.FullName, "project.yml")))
            {
                return project.FullName;
            }
        }

        return null;
    }

    private static string RealPath(string path)
    {
        var full = Path.GetFullPath(path);
        var root = Path.GetPathRoot(full) ?? "";
        var real = root;
        foreach (var segment in full[root.Length..].Split(Path.DirectorySeparatorChar, StringSplitOptions.RemoveEmptyEntries))
        {
            real = Path.Combine(real, segment);
            try
            {
                if (new DirectoryInfo(real).ResolveLinkTarget(returnFinalTarget: true) is { } target)
                {
                    real = RealPath(target.FullName);
                }
            }
            catch (IOException)
            {
                // A link that cannot be followed stays as written: no project is found through it.
            }
        }

        return real;
    }

    private static int Fail(PreviewArgs args, PzError error, int exit)
    {
        if (args.Json)
        {
            Console.Out.Write(PreviewOutput.ErrorJson(error) + "\n");
        }

        // Always on stderr too: a person running --json still sees why it failed.
        SharedInputHelpers.WriteErrors([error]);
        return exit;
    }
}
