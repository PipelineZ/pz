using Pz.Contracts;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>What a scaffold made: the project's sanitized name (what project.yml's <c>name:</c> says) and the
/// absolute directory it was written into.</summary>
[System.Diagnostics.CodeAnalysis.Experimental("PZHOST001")]
public sealed record ScaffoldOutcome(string ProjectName, string TargetDir);

/// <summary>Scaffolds a new project from the embedded <c>Templates/**</c> resources (the single source of truth;
/// there is no copy-from-samples build step, so an installed tool works with no source tree on disk). Which
/// template is a <see cref="TemplateCatalog"/> lookup, never an incidental choice.</summary>
public sealed partial class PzHost
{
    /// <summary>The placeholder every template's <c>project.yml</c> carries as its <c>name:</c>, replaced with
    /// the caller's sanitized project name at scaffold time. Identifier-shaped rather than a moustache so a
    /// template directory is itself a loadable project -- which is what lets the test suite compile the real
    /// scaffold source instead of a copy of it.</summary>
    private const string ProjectNameToken = "pz_new_project";

    /// <summary>Scaffolds <paramref name="templateId"/> into <paramref name="name"/> resolved against
    /// <paramref name="workingDir"/>. Every refusal is <see cref="HostResult{T}.Errors"/> and nothing is written:
    /// an unknown template (PZ0131), a target that is a file or a non-empty directory (PZ0130), a template the
    /// build does not embed (PZ0131). A name that had to be sanitized is an <see cref="HostMessageKind.Advisory"/>;
    /// success adds the <see cref="HostMessageKind.Summary"/> lines a front end prints verbatim.</summary>
    public HostResult<ScaffoldOutcome> Scaffold(string name, string workingDir, string templateId)
    {
        var template = TemplateCatalog.Find(templateId);
        if (template is null)
        {
            var known = string.Join(", ", TemplateCatalog.All.Select(t => t.Id));
            return Refuse(PzErrorCode.InitTemplateUnknown,
                $"no built-in template named '{templateId}'.",
                $"pick one of: {known} (see `pz init --list-templates`)");
        }

        var resourcePrefix = $"Templates/{template.Id}/";
        var targetDir = Path.GetFullPath(name, workingDir);

        if (File.Exists(targetDir))
        {
            return Refuse(PzErrorCode.InitTargetNotEmpty,
                $"target '{targetDir}' already exists and is a file, not a directory.",
                "run `pz init` against a new or empty directory, or remove the existing file first");
        }

        if (Directory.Exists(targetDir) && Directory.EnumerateFileSystemEntries(targetDir).Any())
        {
            return Refuse(PzErrorCode.InitTargetNotEmpty,
                $"target directory '{targetDir}' already exists and is not empty.",
                "run `pz init` against a new or empty directory, or clear this one first");
        }

        var messages = new List<HostMessage>();
        var rawLeaf = Path.GetFileName(targetDir.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
        var projectName = SanitizeProjectName(rawLeaf);
        if (!string.Equals(projectName, rawLeaf, StringComparison.Ordinal))
        {
            messages.Add(new HostMessage(HostMessageKind.Advisory,
                $"'{rawLeaf}' is not a valid pz project name (lowercase [a-z0-9_], leading letter); " +
                $"using '{projectName}' in project.yml instead"));
        }

        Directory.CreateDirectory(targetDir);

        var assembly = typeof(PzHost).Assembly;
        var utf8NoBom = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false);
        var copiedCount = 0;
        foreach (var resourceName in assembly.GetManifestResourceNames())
        {
            var normalized = resourceName.Replace('\\', '/');
            if (!normalized.StartsWith(resourcePrefix, StringComparison.Ordinal))
            {
                continue;
            }

            var relativeSegments = normalized[resourcePrefix.Length..].Split('/', StringSplitOptions.RemoveEmptyEntries);
            var destination = Path.Combine([targetDir, .. relativeSegments]);
            Directory.CreateDirectory(Path.GetDirectoryName(destination)!);

            using var stream = assembly.GetManifestResourceStream(resourceName)
                ?? throw new InvalidOperationException($"embedded resource '{resourceName}' declared but unreadable");
            using var reader = new StreamReader(stream, Encoding.UTF8);
            var content = reader.ReadToEnd().Replace(ProjectNameToken, projectName, StringComparison.Ordinal);
            File.WriteAllText(destination, content, utf8NoBom);
            copiedCount++;
        }

        // The id passed TemplateCatalog.Find above, so the catalog and the embedded resources
        // disagree -- a build/packaging defect, not a user error. Reports rather than claiming
        // success over an empty directory (no silent failures).
        if (copiedCount == 0)
        {
            return Refuse(PzErrorCode.InitTemplateUnknown,
                $"template '{template.Id}' is in the catalog, but no resources under '{resourcePrefix}' " +
                "are embedded in this build.",
                "report this as a pz packaging bug");
        }

        messages.Add(new HostMessage(HostMessageKind.Summary,
            $"scaffolded a new pz project '{projectName}' at {targetDir}"));
        // Echo the SANITIZED project name (not the raw `name` argument) so the hint is always consistent
        // with what project.yml's `name:` actually says -- this matches the common case exactly (bare,
        // already-valid names round-trip unchanged) and stays copy-paste-safe even when the raw argument
        // needed sanitizing (e.g. shell-hazardous characters like `!`).
        messages.Add(new HostMessage(HostMessageKind.Summary,
            "next steps:\n" + string.Format(CultureInfo.InvariantCulture, template.NextSteps, projectName)));
        return new HostResult<ScaffoldOutcome>(new ScaffoldOutcome(projectName, targetDir), [], messages);
    }

    private static HostResult<ScaffoldOutcome> Refuse(string code, string message, string nextStep) =>
        new(null, [new Diagnostic(code, message, null, null, nextStep)], []);

    /// <summary>Lowercase, <c>[a-z0-9_]</c>, leading letter. Any other character (including <c>-</c>, spaces,
    /// punctuation) becomes <c>_</c>; runs of <c>_</c> collapse to one and leading/trailing <c>_</c> are
    /// trimmed, so <c>"My-Proj!"</c> becomes <c>"my_proj"</c>. A result starting with a digit (or empty, e.g. an
    /// all-punctuation input) gets a <c>p_</c> prefix so <c>name:</c> in project.yml always parses as an
    /// identifier-shaped value.</summary>
    public static string SanitizeProjectName(string raw)
    {
        var lowered = raw.ToLowerInvariant();
        var replaced = new StringBuilder(lowered.Length);
        foreach (var ch in lowered)
        {
            replaced.Append(ch is (>= 'a' and <= 'z') or (>= '0' and <= '9') ? ch : '_');
        }

        var collapsed = UnderscoreRuns().Replace(replaced.ToString(), "_").Trim('_');
        return collapsed.Length == 0 || collapsed[0] is < 'a' or > 'z' ? "p_" + collapsed : collapsed;
    }

    [GeneratedRegex("_+")]
    private static partial Regex UnderscoreRuns();
}
