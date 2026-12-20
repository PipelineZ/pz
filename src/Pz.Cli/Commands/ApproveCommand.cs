using System.CommandLine;
using System.Globalization;
using Pz.Core.Loading;
using Pz.Core.Policy;
using Pz.Core.Validation;
using Pz.Host.Policy;

namespace Pz.Cli.Commands;

/// <summary>Records (<c>pz approve &lt;effects-hash&gt;</c>), lists (<c>--list</c>) and revokes (<c>--revoke &lt;hash&gt;</c>) the
/// approvals the plan gate honours for an agent. It recomputes nothing: a person read the plan and says "this hash".
/// Refused for the agent actor (PZ0628), so an agent that has a shell must be told not to use it; locally this is
/// advisory, and server-side enforcement belongs to whatever picks the actor.</summary>
internal static class ApproveCommand
{
    public static Command Create()
    {
        var hashArg = new Argument<string?>("effects-hash")
        {
            Description = "The effectsHash from `pz plan --json` that you reviewed",
            Arity = ArgumentArity.ZeroOrOne,
        };
        var projectOption = new Option<string?>("--project")
        {
            Description = "Project directory (default: current directory)",
        };
        var noteOption = new Option<string?>("--note") { Description = "Why it was approved (kept in the record)" };
        var expiresOption = new Option<string?>("--expires")
        {
            Description = "How long the approval lasts, like 30m, 12h or 7d (default 24h)",
        };
        var listOption = new Option<bool>("--list") { Description = "List the recorded approvals" };
        var revokeOption = new Option<string?>("--revoke") { Description = "Delete the approval recorded for this hash" };

        var command = new Command("approve",
            "Record that you reviewed a plan: an agent's `approved_plan` is honoured only for a hash recorded here. " +
            "Run it yourself, in a shell the agent does not control; refused when the actor is an agent.");
        command.Arguments.Add(hashArg);
        command.Options.Add(projectOption);
        command.Options.Add(noteOption);
        command.Options.Add(expiresOption);
        command.Options.Add(listOption);
        command.Options.Add(revokeOption);
        PolicyArgs.AddTo(command);
        command.SetAction(parse => PolicyArgs.With(parse, () => Execute(
            parse.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parse.GetValue(hashArg), parse.GetValue(noteOption), parse.GetValue(expiresOption),
            parse.GetValue(listOption), parse.GetValue(revokeOption), TimeProvider.System)));
        return command;
    }

    internal static int Execute(
        string projectDir, string? hash, string? note, string? expires, bool list, string? revoke, TimeProvider time)
    {
        var actor = PolicyArgs.ActorValue ??
            (string.Equals(Environment.GetEnvironmentVariable("PZ_ACTOR"), "agent", StringComparison.OrdinalIgnoreCase)
                ? PolicyActor.Agent : PolicyActor.Human);
        if (actor == PolicyActor.Agent)
        {
            return Fail(PzErrorCode.PolicyApproveRefused,
                "approvals are recorded by a person, not by an agent (the actor is 'agent'); nothing was changed");
        }

        if (!File.Exists(Path.Combine(projectDir, "project.yml")))
        {
            return Fail(PzErrorCode.PolicyApproveRefused, $"no project.yml in '{projectDir}'");
        }

        if (list)
        {
            var now = time.GetUtcNow();
            foreach (var record in ApprovalStore.List(projectDir))
            {
                var state = record.ExpiresAt > now ? "active" : "expired";
                var expiry = record.ExpiresAt.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
                var tail = record.Note is null ? string.Empty : "  " + record.Note;
                Console.Out.WriteLine($"{record.Hash}  {state}  expires {expiry}  {record.ApprovedBy}{tail}");
            }

            return ExitCodes.Ok;
        }

        if (revoke is not null)
        {
            if (ApprovalStore.Canonical(revoke) is not { } toRevoke)
            {
                return Fail(PzErrorCode.PolicyApproveRefused, $"'{revoke}' is not an effects hash (sha256: and 64 hex digits)");
            }

            Console.Out.WriteLine(ApprovalStore.Revoke(projectDir, toRevoke)
                ? $"revoked {toRevoke}" : $"no approval was recorded for {toRevoke}");
            return ExitCodes.Ok;
        }

        if (ApprovalStore.Canonical(hash) is not { } canonical)
        {
            return Fail(PzErrorCode.PolicyApproveRefused,
                "usage: pz approve <effects-hash> (sha256: and 64 hex digits, from `pz plan --json`), or --list, or --revoke <hash>");
        }

        var lifetime = ApprovalStore.DefaultLifetime;
        if (expires is not null && (!DurationParser.TryParse(expires, out lifetime) || lifetime <= TimeSpan.Zero))
        {
            return Fail(PzErrorCode.PolicyApproveRefused, $"--expires '{expires}' is not a positive duration like 30m, 12h or 7d");
        }

        var recorded = ApprovalStore.Write(projectDir, canonical, "human:" + Environment.UserName, note, time, lifetime);
        Console.Out.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"approved {recorded.Hash} until {recorded.ExpiresAt.UtcDateTime:yyyy-MM-ddTHH:mm:ssZ}"));
        return ExitCodes.Ok;
    }

    private static int Fail(string code, string message)
    {
        Console.Error.WriteLine($"error {code}: {message}");
        return ExitCodes.ConfigError;
    }
}
