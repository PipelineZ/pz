using System.Text.RegularExpressions;
using Pz.Core.Dag;
using Pz.Core.Loading;
using Pz.Core.Model;
using Pz.Engine.Execution;

namespace Pz.Host;

/// <summary>Builds a run's <see cref="RunSecrets"/>: the values the project read from its environment, the settings of
/// its connections whose key names a credential, and the value of every credential-named <c>key=value</c> pair inside a
/// connection setting (a password in a connection string). A project that marks any column <c>redact: true</c> or
/// <c>pii: true</c> keeps every literal masked, since a conversion error can echo a cell value. Null when the
/// environment was not recorded: the caller then masks every literal.</summary>
internal static partial class RunSecretSet
{
    internal static RunSecrets? Build(IReadOnlyDictionary<string, string> env, PzProject project, CompiledDag dag)
    {
        if (env is not RecordingEnvironment recorded)
        {
            return null;
        }

        var values = new List<string>(recorded.ValuesRead);
        foreach (var connection in project.Connections)
        {
            Collect(connection.Connection, parentKey: null, values);
        }

        return RunSecrets.Create(values, MarksSensitiveColumns(project, dag));
    }

    /// <summary>Any column marked <c>redact</c> or <c>pii</c>: on a read (YAML or a <c>source(..., columns:)</c>
    /// call, both on the DAG's SourceLoad nodes), on an entity, or on a pipeline (ephemeral ones have no node).</summary>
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

    private static void Collect(object? value, string? parentKey, List<string> into)
    {
        switch (value)
        {
            case IReadOnlyDictionary<string, object?> map:
                foreach (var (key, child) in map)
                {
                    Collect(child, key, into);
                }

                break;
            case IDictionary<string, object?> map:
                foreach (var (key, child) in map)
                {
                    Collect(child, key, into);
                }

                break;
            case string text:
                if (parentKey is not null && IsCredentialKey(parentKey))
                {
                    into.Add(text);
                }

                foreach (Match pair in CredentialPair().Matches(text))
                {
                    into.Add(pair.Groups["value"].Value);
                }

                break;
            case System.Collections.IEnumerable list:
                foreach (var item in list)
                {
                    Collect(item, parentKey, into);
                }

                break;
        }
    }

    /// <summary>A key that names a credential. Leans to masking: a false positive only hides a value in an error.</summary>
    internal static bool IsCredentialKey(string key)
    {
        var normalized = key.Replace("-", "_", StringComparison.Ordinal);
        return CredentialWords.Any(w => normalized.Contains(w, StringComparison.OrdinalIgnoreCase));
    }

    private static readonly string[] CredentialWords =
    [
        "password", "passwd", "pwd", "secret", "token", "credential", "sas", "apikey", "api_key", "access_key",
        "account_key", "accountkey", "private_key", "privatekey", "connectionstring", "connection_string", "key_id",
        "session", "signature",
    ];

    [GeneratedRegex(
        @"\b(?:AccountKey|SharedAccessSignature|SharedAccessKey|sig|signature|password|passwd|pwd|token|access_token|refresh_token|secret|client_secret|access_key|secret_key|key_id|session_token|api_key|apikey)\s*=\s*(?<value>[^;&\s""']+)",
        RegexOptions.IgnoreCase)]
    private static partial Regex CredentialPair();
}
