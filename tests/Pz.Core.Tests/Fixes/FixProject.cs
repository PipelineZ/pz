using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Templating;
using Pz.Core.Validation;

namespace Pz.Core.Tests.Fixes;

/// <summary>A project on disk that a fix is applied to and the project re-checked: the loop every fix-it test
/// runs (the error is there, the fix's edits are applied, the same check no longer reports it).</summary>
public sealed class FixProject : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pz-fix-tests", Guid.NewGuid().ToString("N"));

    public FixProject(string connections, params (string File, string Text)[] pipelines)
    {
        Directory.CreateDirectory(Path.Combine(_dir, "pipelines"));
        Write("project.yml", "name: t\nversion: \"1\"\n");
        Write("connections.yml", connections);
        foreach (var (file, text) in pipelines)
        {
            Write(file, text);
        }
    }

    public void Write(string file, string text)
    {
        var path = Path.Combine(_dir, file);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, text);
    }

    public string Read(string file) => File.ReadAllText(Path.Combine(_dir, file));

    /// <summary>Loads and compiles. Errors from either step; the compiled DAG's warnings; the DAG when it compiled.</summary>
    public (IReadOnlyList<PzError> Errors, IReadOnlyList<PzWarning> Warnings, CompiledDag? Dag) Check()
    {
        try
        {
            var project = ProjectLoader.Load(_dir, new Dictionary<string, string>());
            var dag = DagCompiler.Compile(project, new RenderContext(project, "run-1", DateTimeOffset.UnixEpoch));
            return ([], dag.Warnings, dag);
        }
        catch (PzValidationException ex)
        {
            return (ex.Errors, [], null);
        }
    }

    public PzError Error(string code) => Assert.Single(Check().Errors, e => e.Code == code);

    /// <summary>Applies every edit of the fix (a null range creates the file).</summary>
    public void Apply(PzFix fix)
    {
        foreach (var group in fix.Edits.GroupBy(e => e.File))
        {
            if (group.Any(e => e.Range is null))
            {
                var create = Assert.Single(group);
                Assert.False(File.Exists(Path.Combine(_dir, group.Key)));
                Write(group.Key, create.NewText);
                continue;
            }

            var edited = PzText.Apply(Read(group.Key), group);
            Assert.NotNull(edited);
            Write(group.Key, edited);
        }
    }

    public static PzFix Fix(PzError error, string titleContains) =>
        Assert.Single(error.Fixes, f => f.Title.Contains(titleContains, StringComparison.Ordinal));

    public IReadOnlyList<string> NodeIds() =>
        [.. Check().Dag!.Nodes.Select(n => n.Id.Value).Order(StringComparer.Ordinal)];

    public void Dispose() => Directory.Delete(_dir, recursive: true);
}
