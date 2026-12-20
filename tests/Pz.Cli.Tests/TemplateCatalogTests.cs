using Pz.Host;
using System.Reflection;
using Pz.Cli.Commands;

namespace Pz.Cli.Tests;

/// <summary>Binds the on-disk `templates/` tree to what actually ships. Every template is a real
/// project a stranger starts from, so a missing README strands them and a missing .gitignore is
/// invisible until they commit their own run artifacts -- neither failure surfaces from a scaffold
/// that otherwise succeeds, which is why they are asserted structurally here.</summary>
public class TemplateCatalogTests
{
    internal static readonly string[] RequiredFiles =
        ["project.yml", "connections.yml", "README.md", ".gitignore"];

    [Fact]
    public void Every_template_ships_the_required_files()
    {
        var templates = Directory.GetDirectories(TemplatesDir());
        Assert.NotEmpty(templates);

        foreach (var dir in templates)
        {
            foreach (var required in RequiredFiles)
            {
                Assert.True(File.Exists(Path.Combine(dir, required)),
                    $"template '{Path.GetFileName(dir)}' is missing {required}");
            }
        }
    }

    [Fact]
    public void Every_template_gitignores_run_state_and_output()
    {
        foreach (var dir in Directory.GetDirectories(TemplatesDir()))
        {
            var ignored = File.ReadAllText(Path.Combine(dir, ".gitignore"));
            Assert.Contains(".pz/", ignored, StringComparison.Ordinal);
            Assert.Contains("out/", ignored, StringComparison.Ordinal);
        }
    }

    /// <summary>The .gitignore travels through the MSBuild glob, the embed, and the copy-out, and a
    /// dotfile lost at any of those steps fails silently -- the scaffold still succeeds, just without
    /// the file. Asserted against the embedded resources rather than the source tree, because the
    /// source tree is the one place it cannot go missing.</summary>
    [Fact]
    public void Every_template_embeds_its_gitignore()
    {
        var embedded = typeof(TemplateCatalog).Assembly.GetManifestResourceNames()
            .Select(n => n.Replace('\\', '/'))
            .Where(n => n.StartsWith("Templates/", StringComparison.Ordinal))
            .ToArray();

        foreach (var dir in Directory.GetDirectories(TemplatesDir()))
        {
            var id = Path.GetFileName(dir);
            Assert.Contains($"Templates/{id}/.gitignore", embedded);
        }
    }

    /// <summary>The embed and the tree must hold exactly the same files. A file present on disk but
    /// not embedded ships a broken template; a file embedded but not on disk is a run artifact that
    /// leaked into the tool. Neither fails the build on its own, and the second is easy to cause --
    /// these directories are runnable in place. This compares against files ON DISK (minus `.pz`/`out`),
    /// not against what git tracks -- an untracked stray file under <c>templates/</c> would be embedded
    /// and would ship, and this test would not catch it.</summary>
    [Fact]
    public void Embedded_resources_match_the_template_tree()
    {
        var root = TemplatesDir();
        var onDisk = Directory.GetFiles(root, "*", SearchOption.AllDirectories)
            .Select(p => "Templates/" + Path.GetRelativePath(root, p).Replace('\\', '/'))
            .Where(p => !p.Contains("/.pz/", StringComparison.Ordinal)
                     && !p.Contains("/out/", StringComparison.Ordinal))
            .OrderBy(p => p, StringComparer.Ordinal)
            .ToArray();

        var embedded = typeof(TemplateCatalog).Assembly.GetManifestResourceNames()
            .Select(n => n.Replace('\\', '/'))
            .Where(n => n.StartsWith("Templates/", StringComparison.Ordinal))
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(onDisk, embedded);
    }

    /// <summary>Catalog and tree are bound in BOTH directions on purpose: a directory with no entry
    /// is a template nobody can select, and an entry with no directory is a `--template` id that
    /// scaffolds an empty project. Neither shows up as a build or scaffold failure on its own.</summary>
    [Fact]
    public void Catalog_ids_and_template_directories_are_the_same_set()
    {
        var onDisk = Directory.GetDirectories(TemplatesDir())
            .Select(Path.GetFileName)
            .OrderBy(id => id, StringComparer.Ordinal)
            .ToArray();
        var catalog = TemplateCatalog.All
            .Select(t => t.Id)
            .OrderBy(id => id, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(onDisk, catalog);
    }

    /// <summary>A template teaches the layout a project starts with, so it must already be in the layout
    /// `pz fmt` keeps: a fresh scaffold that fails `pz fmt --check` tells a new user their first file is wrong.</summary>
    [Fact]
    public void Every_template_passes_fmt_check()
    {
        foreach (var source in Directory.GetDirectories(TemplatesDir()))
        {
            var copy = CopyTemplate(Path.GetFileName(source));
            try
            {
                var result = new PzHost().Fmt(copy);
                Assert.True(result.Ok, $"template '{Path.GetFileName(source)}' does not format: " +
                    string.Join("; ", result.Errors.Select(e => e.Message)));
                Assert.True(result.Value!.Clean, $"`pz fmt --check` fails on template '{Path.GetFileName(source)}': " +
                    string.Join(", ", result.Value.Changes.Select(c => c.File)));
            }
            finally
            {
                Directory.Delete(copy, recursive: true);
            }
        }
    }

    /// <summary>The empty starting point says what is missing instead of running "0 succeeded" in silence.</summary>
    [Fact]
    public async Task A_project_with_no_pipelines_says_how_to_add_one()
    {
        var copy = CopyTemplate("minimal");
        try
        {
            var notices = new List<string>();
            var opened = new PzHost().Open(copy, new OpenOptions(null, OnMessage: m =>
            {
                if (m.Kind == HostMessageKind.Notice)
                {
                    notices.Add(m.Text);
                }
            }));
            Assert.True(opened.Ok);
            await using (opened.Value!)
            {
                Assert.True(opened.Value!.Compile().Ok);
            }

            Assert.Contains("no pipelines yet: create pipelines/<name>.sql", notices);
        }
        finally
        {
            Directory.Delete(copy, recursive: true);
        }
    }

    /// <summary>A throwaway copy of a template's source tree (no run state or output).</summary>
    internal static string CopyTemplate(string id)
    {
        var source = Path.Combine(TemplatesDir(), id);
        var copy = Path.Combine(Path.GetTempPath(), "pz-template-" + Guid.NewGuid().ToString("N"));
        foreach (var file in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(source, file);
            if (relative.Split(Path.DirectorySeparatorChar)[0] is ".pz" or "out")
            {
                continue;
            }

            var target = Path.Combine(copy, relative);
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }

        return copy;
    }

    [Fact]
    public void Default_template_is_in_the_catalog() =>
        Assert.NotNull(TemplateCatalog.Find(TemplateCatalog.DefaultId));

    internal static string TemplatesDir()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Pz.slnx")))
        {
            dir = dir.Parent;
        }

        var root = dir?.FullName ?? throw new InvalidOperationException("Pz.slnx not found above test base dir");
        return Path.Combine(root, "templates");
    }
}
