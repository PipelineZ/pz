using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;

namespace Pz.Host;

/// <summary>The one rule of an overlay: it may change what SQL compiles and is shown, never the project's security
/// posture. A project loaded with an overlay in effect keeps the saved project.yml's <c>extensions:</c> (native DuckDB
/// code), <c>connectors:</c> (connector packages) and <c>state:</c> backend; an unsaved change to any of them is
/// reported as a notice and takes effect when the file is saved. policy.yml is resolved from disk by every caller
/// (see <see cref="PzHost.Open"/>). No verb that shows data (fresh preview), runs, connects, writes or installs packages
/// reads an overlay; those refuse with PZ0619. An overlay session also renders with the permissive environment, so
/// no value of this machine's environment reaches a buffer's output or errors.</summary>
internal static class OverlayPosture
{
    internal const string Notice =
        "project.yml has unsaved changes to extensions:, connectors: or state:, which take effect when the file is saved";

    /// <summary><paramref name="project"/> with the saved posture when an overlay is in effect; as is otherwise.
    /// <paramref name="changed"/> is true when the buffers tried to change it.</summary>
    internal static PzProject Pin(PzProject project, string projectDir, IReadOnlyDictionary<string, string> env,
        out bool changed)
    {
        changed = false;
        if (!ProjectFiles.OverlayActive)
        {
            return project;
        }

        var (extensions, connectors, state) = ProjectLoader.SavedPosture(projectDir, env);
        changed = !extensions.SequenceEqual(project.Extensions, StringComparer.Ordinal)
            || !connectors.SequenceEqual(project.Connectors)
            || !Equals(state, project.State);
        return changed ? project with { Extensions = extensions, Connectors = connectors, State = state } : project;
    }

    /// <summary>PZ0619 for a verb that never reads unsaved buffers.</summary>
    internal static PzError Refused(string what) => new(PzErrorCode.OverlayRefused,
        $"{what} reads the saved project only, not unsaved editor buffers.", null, null, "save the files, then try again");
}
