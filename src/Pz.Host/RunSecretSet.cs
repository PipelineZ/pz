using System.Text.RegularExpressions;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Core.Validation;
using Pz.Engine.Execution;

namespace Pz.Host;

/// <summary>Builds a run's <see cref="RunSecrets"/>, failing closed. Credentials (masked anywhere): every value the
/// project read from its environment (each <c>${VAR}</c> and <c>env()</c>, the only way pz takes a secret from
/// outside the project), every connection or read setting under a credential-named key (<see cref="SecretKeys"/>,
/// header words included, numbers too) and every credential-named <c>key=value</c> pair inside a setting.
/// Configured values (masked as whole tokens): every other string in a connection's settings, its entities' read
/// options and the project's vars. A project
/// that marks any column <c>redact: true</c> or <c>pii: true</c> keeps every literal masked, since a conversion error
/// can echo a cell value. Null when the environment was not recorded: the caller then masks every literal.</summary>
internal static partial class RunSecretSet
{
    internal static RunSecrets? Build(IReadOnlyDictionary<string, string> env, PzProject project, CompiledDag dag)
    {
        if (env is not RecordingEnvironment recorded)
        {
            return null;
        }

        var credentials = new List<string>(recorded.ValuesRead);
        var configured = new List<string>();
        foreach (var connection in project.Connections)
        {
            Collect(connection.Connection, parentKey: null, credentials, configured);
            foreach (var dataset in connection.Datasets)
            {
                Collect(dataset.Options, parentKey: null, credentials, configured);
            }
        }

        // Project vars (`vars:` and `--vars`) render into SQL as text, so they are masked like settings.
        Collect(project.Vars, parentKey: null, credentials, configured);
        // A typed var read from the environment renders as its coerced text (` 0042` as `42`), which no longer matches the
        // value the environment held: that text is a credential too.
        foreach (var decl in project.VarDecls.Where(d => d.FromEnv))
        {
            foreach (var value in new[] { decl.Value, decl.Default })
            {
                if (value is not null && Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) is { Length: > 0 } text)
                {
                    credentials.Add(text);
                }
            }
        }

        return RunSecrets.Create(credentials, configured, MarksSensitiveColumns(project, dag));
    }

    /// <summary>Any column marked <c>redact</c> or <c>pii</c>: on a read (YAML or a <c>source(..., columns:)</c>
    /// call, both on the DAG's SourceLoad nodes), on an entity, or on a pipeline (ephemeral ones have no node).</summary>
    /// <summary>Every column name marked <c>redact</c> or <c>pii</c> anywhere in the project: on any DAG node, any
    /// pipeline (ephemeral ones included, which have no node), any entity or read. Masking keys on the name across the
    /// whole project, since a marked column can pass through a pipeline that does not mark it again.</summary>
    internal static List<string> MarkedNames(PzProject project, CompiledDag dag) =>
    [
        .. dag.Nodes.SelectMany(n => Pz.Engine.Preview.PreviewTarget.MarksOf(n, Pz.Engine.Preview.ActorKind.Ai)),
        .. project.Pipelines.SelectMany(p => p.RedactedColumns.Concat(p.ColumnIntents.Where(c => c.Pii).Select(c => c.Name))),
        .. project.Connections.SelectMany(c => c.EntityIntents.Values.SelectMany(e => e.Columns.Where(col => col.Pii).Select(col => col.Name))),
        .. project.Connections.SelectMany(c => c.Datasets.SelectMany(d => d.RedactedColumns.Concat(IntentRules.PiiColumns(c, d)))),
    ];

    internal static bool MarksSensitiveColumns(PzProject project, CompiledDag dag) =>
        project.Pipelines.Any(p => p.RedactedColumns.Count > 0 || p.ColumnIntents.Any(c => c.Pii)) ||
        project.Connections.Any(c =>
            c.EntityIntents.Values.Any(e => e.Columns.Any(col => col.Pii)) ||
            c.Datasets.Any(d => d.RedactedColumns.Count > 0 || d.ColumnIntents.Any(col => col.Pii))) ||
        dag.Nodes.Any(n => n.Definition switch
        {
            SourceDatasetDef source => source.Dataset.RedactedColumns.Count > 0 ||
                IntentRules.PiiColumns(source.Source, source.Dataset).Count > 0,
            PipelineDef pipeline => pipeline.RedactedColumns.Count > 0 || pipeline.ColumnIntents.Any(c => c.Pii),
            _ => false,
        });

    private static void Collect(object? value, string? parentKey, List<string> credentials, List<string> configured,
        string? key = null)
    {
        switch (value)
        {
            case IReadOnlyDictionary<string, object?> map:
                foreach (var (childKey, child) in map)
                {
                    Collect(child, key, credentials, configured, childKey);
                }

                break;
            case IDictionary<string, object?> map:
                foreach (var (childKey, child) in map)
                {
                    Collect(child, key, credentials, configured, childKey);
                }

                break;
            case string text:
                var credential = key is not null &&
                    (SecretKeys.IsSecretKey(key, parentKey) || SecretKeys.IsSecretKeyForMasking(key));
                (credential ? credentials : configured).Add(text);
                foreach (Match pair in CredentialPair().Matches(text))
                {
                    credentials.Add(pair.Groups["value"].Value);
                }

                break;
            case long or int or double or decimal or bool when key is not null &&
                    (SecretKeys.IsSecretKey(key, parentKey) || SecretKeys.IsSecretKeyForMasking(key)):
                // A credential YAML read as a number (`password: 12345678`) is still a credential.
                credentials.Add(Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture)!);
                break;
            case System.Collections.IEnumerable list:
                foreach (var item in list)
                {
                    Collect(item, parentKey, credentials, configured, key);
                }

                break;
        }
    }

    [GeneratedRegex(
        @"\b(?:AccountKey|SharedAccessSignature|SharedAccessKey|sig|signature|password|passwd|pwd|token|access_token|refresh_token|secret|client_secret|access_key|secret_key|key_id|session_token|api_key|apikey)\s*=\s*(?<value>[^;&\s""']+)",
        RegexOptions.IgnoreCase)]
    private static partial Regex CredentialPair();
}
