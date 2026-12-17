using System.CommandLine;
using Pz.Host;
using Pz.Core.Validation;

namespace Pz.Cli.Commands;

/// <summary>`pz init &lt;name&gt;`: scaffolds a new project from the embedded <c>Templates/**</c>
/// resources (the single source of truth; there is no copy-from-samples build step, so an installed
/// tool works with no source tree on disk).
///
/// Which template to scaffold is a catalog lookup (<see cref="TemplateCatalog"/>), never an
/// incidental choice: the default is <see cref="TemplateCatalog.DefaultId"/>, and any other built-in
/// is opt-in via <c>--template &lt;id&gt;</c>. `pz init --list-templates` browses the catalog without
/// scaffolding anything.</summary>
internal static class InitCommand
{
    public static Command Create()
    {
        var nameArgument = new Argument<string?>("name")
        {
            Description = "Directory to scaffold the new project into ('.' scaffolds into the current directory)",
            Arity = ArgumentArity.ZeroOrOne,
        };
        var templateOption = new Option<string>("--template", "-t")
        {
            Description = $"Which built-in template to scaffold (default: {TemplateCatalog.DefaultId}). "
                + "`pz init --list-templates` shows them all",
            DefaultValueFactory = _ => TemplateCatalog.DefaultId,
        };
        var listOption = new Option<bool>("--list-templates")
        {
            Description = "List every built-in template and exit",
        };
        var command = new Command("init", "Scaffold a new pz project from a built-in template");
        command.Arguments.Add(nameArgument);
        command.Options.Add(templateOption);
        command.Options.Add(listOption);
        command.SetAction(parseResult => Execute(
            parseResult.GetValue(nameArgument),
            Directory.GetCurrentDirectory(),
            parseResult.GetValue(templateOption)!,
            parseResult.GetValue(listOption)));
        return command;
    }

    internal static int Execute(string? name, string workingDir, string templateId, bool listTemplates = false)
    {
        if (listTemplates && name is not null)
        {
            return Fail(PzErrorCode.InitInvocationInvalid,
                "`--list-templates` lists the catalog and scaffolds nothing, but a project name was also given.",
                "run `pz init --list-templates` to browse, or `pz init <name> --template <id>` to scaffold");
        }

        if (listTemplates)
        {
            ListTemplates();
            return ExitCodes.Ok;
        }

        if (name is null)
        {
            return Fail(PzErrorCode.InitInvocationInvalid,
                "no project name given.",
                "run `pz init <name>` to scaffold, or `pz init --list-templates` to see what is available");
        }

        var scaffold = new PzHost().Scaffold(name, workingDir, templateId);
        foreach (var message in scaffold.Messages)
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

        if (!scaffold.Ok)
        {
            SharedInputHelpers.WriteErrors(scaffold.Errors);
            return ExitCodes.ConfigError;
        }

        return ExitCodes.Ok;
    }

    private static int Fail(string code, string message, string nextStep)
    {
        Console.Error.WriteLine($"error {new PzError(code, message, null, null, nextStep)}");
        return ExitCodes.ConfigError;
    }

    private static void ListTemplates()
    {
        Console.WriteLine("built-in templates (`pz init <name> --template <id>`):");
        foreach (var template in TemplateCatalog.All)
        {
            var marker = template.Runnability switch
            {
                TemplateRunnability.Offline => "runs offline",
                TemplateRunnability.NeedsNetwork => "needs network",
                TemplateRunnability.NeedsDatabase => "needs a database",
                _ => "nothing to run yet",
            };
            var star = string.Equals(template.Id, TemplateCatalog.DefaultId, StringComparison.Ordinal)
                ? " (default)"
                : string.Empty;
            Console.WriteLine($"  {template.Id}{star}");
            Console.WriteLine($"      {template.Summary} [{marker}]");
        }
    }

    internal static string SanitizeProjectName(string raw) => PzHost.SanitizeProjectName(raw);
}
