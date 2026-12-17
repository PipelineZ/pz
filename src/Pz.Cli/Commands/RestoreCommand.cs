using Pz.Host;
using System.CommandLine;
using System.Runtime.InteropServices;
using Pz.Connectors.Abstractions;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.PackageManagement.Hosting;
using Pz.PackageManagement.Restore;

namespace Pz.Cli.Commands;

/// <summary>`pz restore`: resolves declared non-builtin connector packages (see
/// <see cref="BuiltinConnectors.PackageIds"/>) against the host feeds (<c>--feeds</c>, else
/// <c>PZ_FEEDS</c>, else nuget.org; see <see cref="HostFeeds"/>), materializes them under
/// <c>.pz/packages</c> via the content-addressed cache, and writes <c>pz.lock.json</c>. A project
/// whose connectors are all builtin has nothing to restore: no lock is written, nothing is deleted.
///
/// <para>An existing lock is honoured, not overwritten: every package it names is restored at exactly
/// the locked version and must hash to the locked sha512 (PZ0327 otherwise), so a range in project.yml
/// cannot float between restores and a same-version republish cannot slip in. A requirement the lock no
/// longer satisfies (a bumped version, a new or removed connector) is PZ0321 with <c>--update</c> as the
/// next step; <c>--update</c> is the one way to re-resolve against the feeds and write a new lock. A
/// malformed lock is never regenerated silently either: it too needs <c>--update</c>.</para>
///
/// <para>A lock honoured for exactly this host, with every package already content-verified in the
/// local package cache, never touches a feed at all (<see cref="PackageMaterializer.TryMaterializeFromCache"/>):
/// once a project has restored once, every later restore that changes nothing succeeds offline. Any
/// other failure while contacting a feed or writing under <c>.pz</c> — one <see cref="RestoreException"/>
/// does not already name — is mapped by <see cref="RestoreFailureMapper"/> to PZ0328 (feed unreachable or
/// refused) or PZ0329 (a local disk failure) instead of escaping as a raw exception.</para></summary>
internal static class RestoreCommand
{
    public static Command Create()
    {
        var projectOption = new Option<string?>("--project") { Description = "Project directory (default: current directory)" };
        var feedsOption = new Option<string[]>("--feeds")
        {
            Description = "NuGet feed URL or local folder path, in probe order; repeatable. " +
                "Overrides PZ_FEEDS; default nuget.org.",
            Arity = ArgumentArity.ZeroOrMore,
        };
        var updateOption = new Option<bool>("--update")
        {
            Description = "Ignore the existing pz.lock.json: re-resolve every declared connector against " +
                "the feeds and write a new lock. Without it, an existing lock pins every package to its " +
                "locked version and content.",
        };
        var command = new Command("restore",
            "Resolve declared non-builtin connectors against the host feeds (--feeds, else PZ_FEEDS, " +
            "else nuget.org), materialize them under .pz/packages, and write pz.lock.json. An existing " +
            "lock pins what is restored; --update re-resolves it.");
        command.Options.Add(projectOption);
        command.Options.Add(feedsOption);
        command.Options.Add(updateOption);
        command.SetAction((parseResult, ct) => Execute(
            parseResult.GetValue(projectOption) ?? Directory.GetCurrentDirectory(),
            parseResult.GetValue(feedsOption), parseResult.GetValue(updateOption), ct));
        return command;
    }

    internal static async Task<int> Execute(
        string projectDir, IReadOnlyList<string>? feeds, bool update, CancellationToken ct)
    {
        var result = await new PzHost().RestoreAsync(projectDir, feeds, update, Print, ct);
        SharedInputHelpers.WriteErrors(result.Errors);
        return result.Ok ? ExitCodes.Ok : ExitCodes.ConfigError;
    }

    /// <summary>A restore's own lines: verbatim ones on stdout, the resolver's warnings on stderr.</summary>
    private static void Print(HostMessage message)
    {
        if (message.Kind == HostMessageKind.Summary)
        {
            Console.WriteLine(message.Text);
        }
        else
        {
            SharedInputHelpers.PrintAdvisory(message);
        }
    }

    internal static string? AmbientIdentityLine(string packageDir) => PzHost.AmbientIdentityLine(packageDir);
}
