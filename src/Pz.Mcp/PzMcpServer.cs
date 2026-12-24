using Pz.Host;
using System.Text.Json;
using ModelContextProtocol.Server;
using Pz.Mcp.Docs;
using Pz.Mcp.Handlers;

namespace Pz.Mcp;

/// <summary>Assembles the pz tool surface. Execution tools exist ONLY when allowRun is
/// true — absent from the listing, not present-but-refusing: the capability boundary
/// is the operator's server flag, not the model's choice.
///
/// Wire-schema convention: the MCP C# SDK emits each delegate's C# PARAMETER NAMES
/// verbatim into a tool's JSON input schema (its snake_case policy applies only when deriving a tool
/// NAME from a method name), so the lambda parameters below are deliberately spelled snake_case — the
/// input surface then matches the envelope's own <c>next_step</c>/<c>run_id</c> style and, more
/// importantly, matches <c>https://pipelinez.dev/reference/mcp-contract/</c>, which is an append-only stability
/// contract. For the same reason every genuinely-optional input carries a C# default
/// value: the SDK's schema inference marks a defaulted parameter as NOT required, which is what makes
/// `pz_validate` callable without `connect` and `pz_run` callable with only `all`. Renaming a parameter
/// here, or removing a default, is a breaking change to that contract.</summary>
public static class PzMcpServer
{
    /// <summary>One client for the process, with a timeout short enough that an unreachable docs site
    /// fails fast into PZ0607 instead of stalling an agent behind the default 100-second wait.</summary>
    private static readonly Lazy<HttpClient> SharedDocsHttp = new(() => new HttpClient
    {
        Timeout = TimeSpan.FromSeconds(15),
    });

    /// <summary>The description every option-map parameter publishes.</summary>
    private const string OptionMapDescription =
        "YAML option keys and values for this block, nested exactly as they appear in " +
        "connections.yml (see pz_connector_reference for the connector's own schema).";

    /// <summary>The schema the SDK infers for a <see cref="JsonElement"/> parameter is the boolean
    /// schema <c>true</c> — "any value", which tells a reader nothing about the one shape the handler
    /// accepts. Every such parameter here (<c>connection</c>, <c>read</c>, <c>write</c>) is a mapping
    /// of YAML option keys, so republish it as a typed object: an agent choosing its first call reads
    /// the schema, and "any value" is the one answer that cannot guide it.
    ///
    /// Deliberately narrow — it rewrites a node only when that node is the untyped one and the
    /// parameter really is a JsonElement, so no other tool's schema is touched.</summary>
    private static readonly Microsoft.Extensions.AI.AIJsonSchemaCreateOptions OptionMapSchema = new()
    {
        TransformSchemaNode = static (context, node) =>
        {
            if (context.TypeInfo.Type != typeof(JsonElement) && context.TypeInfo.Type != typeof(JsonElement?))
            {
                return node;
            }

            // Two shapes reach here: `true` (a required JsonElement) arrives as a JsonValue, while an
            // optional JsonElement? arrives as an object carrying only its `default`. Keep whatever
            // the SDK put there — dropping `default` would make the parameter read as required.
            var schema = node as System.Text.Json.Nodes.JsonObject ?? [];
            schema["type"] = "object";
            schema["description"] = OptionMapDescription;
            return schema;
        },
    };

    /// <summary>The same republishing as <see cref="OptionMapSchema"/> for the one JsonElement parameter that
    /// is not an option map: <c>pz_run</c>'s and <c>pz_preview</c>'s <c>vars</c> (the <c>--vars</c> object).</summary>
    private static readonly Microsoft.Extensions.AI.AIJsonSchemaCreateOptions VarsSchema = new()
    {
        TransformSchemaNode = static (context, node) =>
        {
            if (context.TypeInfo.Type != typeof(JsonElement) && context.TypeInfo.Type != typeof(JsonElement?))
            {
                return node;
            }

            var schema = node as System.Text.Json.Nodes.JsonObject ?? [];
            schema["type"] = "object";
            schema["description"] = "Overrides for the project's declared vars, as a JSON object (the same as " +
                "`--vars` on the CLI), e.g. {\"since\": \"2026-01-01\"}.";
            return schema;
        },
    };

    /// <param name="docsHttp">Overrides the HTTP client the documentation tools use. Production passes
    /// nothing; tests pass a client over a stub handler so the doc tools are exercised without a
    /// network.</param>
    /// <param name="allowData">Registers pz_preview and pz_staging_query: tools whose results carry rows of the
    /// project's data. Independent of <paramref name="allowRun"/>.</param>
    public static McpServerOptions CreateOptions(
        string projectDir, PzHost pz, bool allowRun, HttpClient? docsHttp = null, bool allowData = false)
    {
        var tools = new List<McpServerTool>
        {
            McpServerTool.Create(
                (CancellationToken ct) => VerifyTools.CompileAsync(projectDir, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_compile",
                    Description = "Compile the project: render pipelines, build the DAG. Returns the DAG or aggregate PZ errors.",
                }),
            McpServerTool.Create(
                (CancellationToken ct, bool full_refresh = false) => VerifyTools.PlanAsync(projectDir, pz, ct, full_refresh),
                new McpServerToolCreateOptions
                {
                    Name = "pz_plan",
                    Description = "Show the per-node execution strategy (native scan/copy vs. the universal batch " +
                        "path) the engine would use, and why, plus the effects a run would have and their hash " +
                        "(effects_hash) for approval. Read-only — does not write plan.json.",
                }),
            McpServerTool.Create(
                () => PolicyTools.Policy(projectDir, pz),
                new McpServerToolCreateOptions
                {
                    Name = "pz_policy",
                    Description = "The policy.yml rules that apply to you (an agent) in this environment: what you may run, " +
                        "which connections you may read and write, which strategies need an approved plan, which columns " +
                        "are hidden, and the budgets. Read-only; call it before planning. Policy only narrows what the " +
                        "server's flags allow. With no policy.yml, present is false and nothing is restricted.",
                }),
            McpServerTool.Create(
                (CancellationToken ct, bool connect = false) =>
                    VerifyTools.ValidateAsync(projectDir, connect, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_validate",
                    Description = "Validate config, connector option schemas, and SQL. Set connect=true to also " +
                        "probe live connections and fetch schemas.",
                }),
            McpServerTool.Create(
                () => IntrospectTools.Overview(projectDir),
                new McpServerToolCreateOptions
                {
                    Name = "pz_project_overview",
                    Description = "Summarize the project: flows, connections and their entities (names/types " +
                        "only, never config values), pipelines and their refs/sources/sinks, and the compiled DAG.",
                }),
            McpServerTool.Create(
                (CancellationToken ct) => IntrospectTools.ConnectorReferenceAsync(projectDir, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_connector_reference",
                    Description = "List every connector type this project uses, with its capability flags and " +
                        "raw JSON Schemas for the connection block, per-dataset read options and write options. An external " +
                        "connector is started once, without its connection's values, to read them; one that cannot " +
                        "start has an error instead of schemas.",
                }),
            McpServerTool.Create(
                (int limit = HistoryTools.DefaultLimit) => HistoryTools.Runs(projectDir, limit, pz),
                new McpServerToolCreateOptions
                {
                    Name = "pz_runs",
                    Description = "List prior runs, newest first: run_id, command (run or test), status, started_at, " +
                        "finished_at, duration_ms, and per-status node counts (succeeded, failed, skipped, reused, " +
                        "carried_forward). Metadata only -- no rows, no error messages. limit: how many (default 20).",
                }),
            McpServerTool.Create(
                (string? code = null) => ExplainTools.Explain(code, out _),
                new McpServerToolCreateOptions
                {
                    Name = "pz_explain",
                    Description = "Look up a pz error code offline: its name, area, and what triggers it and how to fix " +
                        "it. code accepts PZ0214, pz0214 or 0214; omit it to get the whole catalog.",
                }),
            McpServerTool.Create(
                (string node, CancellationToken ct, string? column = null, string? direction = null, int? depth = null) =>
                    LineageTools.LineageAsync(projectDir, pz, node, column, direction, depth, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_lineage",
                    Description = "Column-level lineage: which upstream columns a node's (or one column's) values are " +
                        "computed from, and which downstream columns depend on it. node is a pipeline name or " +
                        "connection.entity for a source or sink; column is optional. direction: upstream (default " +
                        "for a node), downstream, or both (default for a column); depth limits the hops. Each edge " +
                        "has a class (direct, derived, aggregated, opaque) and a role: output, or filter/join for " +
                        "columns that only shape which rows come out. Opaque edges are a flagged superset with an " +
                        "opaqueReason, never a guess. Metadata only -- no rows. Needs the project to compile; " +
                        "a source with no columns: contract and no prior run has unbound columns.",
                }),
            McpServerTool.Create(
                () => IntrospectTools.State(projectDir, pz),
                new McpServerToolCreateOptions
                {
                    Name = "pz_state",
                    Description = "Report stored watermarks, sync-state, and schema baselines, plus the latest run's summary.",
                }),
            McpServerTool.Create(
                (string connection, string entity, CancellationToken ct, JsonElement? read = null) =>
                    IntrospectTools.EntitySchemaAsync(
                        projectDir, connection, entity, ToConnectionOptionsOrNull(read), pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = OptionMapSchema,
                    Name = "pz_entity_schema",
                    Description = "Live schema fetch for one connection+entity: opens the connection and " +
                        "fetches its columns/types. Works for an entity not yet declared under the " +
                        "connection's entities: block -- an entity is just a name in that place. `read` " +
                        "supplies the options (e.g. format/path) the connector's schema discovery needs " +
                        "for an undeclared entity when the connection's default naming convention does " +
                        "not apply; for an already-declared entity its declared read is used and the result says so. Read-only — does not write " +
                        ".pz/target/schemas.json.",
                }),
            McpServerTool.Create(
                (string name, string connector, JsonElement connection, CancellationToken ct) =>
                    AuthoringTools.AddConnectionAsync(
                        projectDir, name, connector, ToConnectionOptions(connection), pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = OptionMapSchema,
                    Name = "pz_add_connection",
                    Description = "Add a new connection to connections.yml. Validates before writing, refuses " +
                        "literal credentials (use ${VAR}), and self-verifies after applying.",
                }),
            McpServerTool.Create(
                (string name, string connector, JsonElement connection, CancellationToken ct) =>
                    AuthoringTools.UpdateConnectionAsync(
                        projectDir, name, connector, ToConnectionOptions(connection), pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = OptionMapSchema,
                    Name = "pz_update_connection",
                    Description = "Replace an existing connection's connector + options wholesale -- this DROPS " +
                        "the connection's entities: block (re-add with pz_add_entity; the result reports " +
                        "dropped_entities). Pass every option the connection should keep, not just the changed " +
                        "one. Validates before writing, refuses literal credentials (use ${VAR}), and " +
                        "self-verifies after applying.",
                }),
            McpServerTool.Create(
                (string name, CancellationToken ct) =>
                    AuthoringTools.RemoveConnectionAsync(projectDir, name, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_remove_connection",
                    Description = "Remove a connection from connections.yml. Stays applied even if a pipeline " +
                        "still reads from it -- self-verify reports the resulting errors.",
                }),
            McpServerTool.Create(
                (string connection, string entity, CancellationToken ct,
                        JsonElement? read = null, JsonElement? write = null) =>
                    AuthoringTools.AddEntityAsync(
                        projectDir, connection, entity, ToConnectionOptionsOrNull(read), ToConnectionOptionsOrNull(write),
                        pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = OptionMapSchema,
                    Name = "pz_add_entity",
                    Description = "Add a new entity (read:/write: options) under an existing connection in " +
                        "connections.yml. Self-verifies after applying.",
                }),
            McpServerTool.Create(
                (string connection, string entity, CancellationToken ct,
                        JsonElement? read = null, JsonElement? write = null) =>
                    AuthoringTools.SetEntityOptionsAsync(
                        projectDir, connection, entity, ToConnectionOptionsOrNull(read), ToConnectionOptionsOrNull(write),
                        pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = OptionMapSchema,
                    Name = "pz_set_entity_options",
                    Description = "Replace an existing entity's read:/write: options wholesale. Self-verifies " +
                        "after applying.",
                }),
            McpServerTool.Create(
                (string connection, string entity, CancellationToken ct) =>
                    AuthoringTools.RemoveEntityAsync(projectDir, connection, entity, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_remove_entity",
                    Description = "Remove an entity from a connection. Stays applied even if a pipeline still " +
                        "reads/writes it -- self-verify reports the resulting errors.",
                }),
            McpServerTool.Create(
                (string name, string sql, CancellationToken ct, string? checks_yaml = null) =>
                    AuthoringTools.WritePipelineAsync(projectDir, name, sql, checks_yaml, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_write_pipeline",
                    Description = "Create or replace pipelines/<name>.sql, plus an optional " +
                        "pipelines/configs/<name>.yml checks sidecar (written verbatim). Self-verifies after " +
                        "writing.",
                }),
            McpServerTool.Create(
                (CancellationToken ct, string? fingerprint = null, string? code = null, string? file = null,
                        int? line = null, int fix_index = 0) =>
                    AuthoringTools.ApplyFixAsync(projectDir, fingerprint, code, file, line, fix_index, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_apply_fix",
                    Description = "Apply one fix of a diagnostic pz_validate/pz_compile reports now. Name the " +
                        "diagnostic by fingerprint, or by code with the file and line it was reported at; " +
                        "fix_index (default 0) picks among its fixes[]. The edits are range edits applied to " +
                        "every file or none (comments and layout stay); PZ0614 and nothing written when the " +
                        "diagnostic is gone, the files changed, or the choice is ambiguous. Self-verifies " +
                        "after applying.",
                }),
            McpServerTool.Create(
                (string name, CancellationToken ct) =>
                    AuthoringTools.RemovePipelineAsync(projectDir, name, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_remove_pipeline",
                    Description = "Delete a pipeline's .sql file and its checks sidecar, if any. Stays applied " +
                        "even if another pipeline still ref()s it -- self-verify reports the resulting errors.",
                }),
            McpServerTool.Create(
                (string template = "minimal") => AuthoringTools.InitProject(projectDir, template, pz),
                new McpServerToolCreateOptions
                {
                    Name = "pz_init_project",
                    Description = "Scaffold a new pz project into this server's own project directory, and " +
                        "list the files written. template (default \"minimal\", same as `pz init`): the " +
                        "built-in template id to scaffold. Pick \"minimal\" unless the user actually asked " +
                        "to see a worked example -- every other template's pipelines compile and would run. " +
                        "\"minimal\" -- project.yml + connections.yml + README + .gitignore, ready to author " +
                        "against; nothing to run yet. \"sample\" -- runnable four-pipeline demo over local " +
                        "CSVs; runs offline. \"incremental\" -- watermark-bounded reads over local CSVs; runs " +
                        "offline, and running it twice lands nothing the second time. \"http\" -- GitHub REST " +
                        "API to a parquet delta log; needs internet, no credentials. \"sqlserver\" -- " +
                        "incremental merge with data-quality checks; needs a live SQL Server -- do not pick " +
                        "this unless the user has one reachable. Refuses if the directory already exists and " +
                        "is not empty.",
                }),
        };

        // The documentation tools. Alone among the surface, these three read from the network — the
        // docs are published on the site rather than embedded, so an agent gets what is currently
        // true instead of what shipped with this build. Also alone in taking no project directory:
        // documentation is worth consulting before a project exists.
        var docs = new DocsCatalog(docsHttp ?? SharedDocsHttp.Value);
        tools.Add(McpServerTool.Create(
            (CancellationToken ct) => DocsTools.ListAsync(docs, ct),
            new McpServerToolCreateOptions
            {
                Name = "pz_docs_list",
                Description = "List every published pz documentation page: slug, title, one-line summary, " +
                    "and URL. Needs network access; PZ0607 if the docs site is unreachable.",
            }));
        tools.Add(McpServerTool.Create(
            (string query, CancellationToken ct, int limit = 10) => DocsTools.SearchAsync(docs, query, limit, ct),
            new McpServerToolCreateOptions
            {
                Name = "pz_docs_search",
                Description = "Search the pz documentation by keyword, best matches first, with matching " +
                    "excerpts. Good for error codes (PZ0214), option names (force_universal), and concepts. " +
                    "Needs network access; PZ0607 if the docs site is unreachable.",
            }));
        tools.Add(McpServerTool.Create(
            (string slug, CancellationToken ct) => DocsTools.GetAsync(docs, slug, ct),
            new McpServerToolCreateOptions
            {
                Name = "pz_docs_get",
                Description = "Fetch one documentation page's full markdown by slug, as reported by " +
                    "pz_docs_list or pz_docs_search. Needs network access; PZ0607 if unreachable.",
            }));

        // pz_run is registered under --allow-run, or under --allow-data alone for sandbox runs only (a sandbox
        // changes nothing real; a real run still needs --allow-run).
        if (allowRun || allowData)
        {
            tools.Add(McpServerTool.Create(
                (CancellationToken ct, string[]? flow_names = null, bool all = false, bool full_refresh = false,
                        string? select = null, JsonElement? vars = null, bool sandbox = false, int? slice = null,
                        bool compare = false, string? approved_plan = null,
                        IProgress<ModelContextProtocol.ProgressNotificationValue>? progress = null) =>
                    ExecutionTools.RunAsync(
                        projectDir, flow_names ?? [], all, full_refresh, pz, ct, select, ToVarsJson(vars),
                        sandbox, slice, compare, allowRun, allowData, approved_plan, progress),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = VarsSchema,
                    Name = "pz_run",
                    Description = "Execute a named flow. Moves real data and advances watermarks. " +
                        "flow_names: the flow(s) to run (each runs that node plus every ancestor/descendant); " +
                        "all: run the whole project; neither (in a 2+-flow project) is PZ0215 -- name a flow " +
                        "or pass all=true. select: a node selector (the `pz run --select` grammar) instead of " +
                        "flow_names. vars: a JSON object of var overrides (`--vars`). " +
                        "sandbox=true instead changes nothing real: sources are read for real but capped at " +
                        "`slice` rows each (1-100000, default 100), sinks write to a DuckDB file under " +
                        ".pz/sandbox/ instead of their target, cdc is read as a snapshot, state is untouched; " +
                        "the result carries change_report (effects, schemas, checks, plan; counts are of the " +
                        "slice). The report is information: only node or check failures make the exit non-zero. " +
                        "Sample rows in the report and compare=true (the real sinks' row counts) need " +
                        "--allow-data; a real run (sandbox=false) needs --allow-run. approved_plan: the effects_hash " +
                        "(from pz_plan) a person approved; the run is refused (PZ0625) unless its effects hash to exactly " +
                        "that, and policy.yml approval rules (PZ0623) are satisfied only by it. Call pz_policy first: " +
                        "an agent never approves its own plan.",
                }));
        }

        if (allowRun)
        {
            tools.Add(McpServerTool.Create(
                (CancellationToken ct, bool full_refresh = false, string? approved_plan = null,
                        IProgress<ModelContextProtocol.ProgressNotificationValue>? progress = null,
                        string? run_id = null) =>
                    ExecutionTools.RetryAsync(projectDir, full_refresh, pz, ct, approved_plan, progress, run_id),
                new McpServerToolCreateOptions
                {
                    Name = "pz_retry",
                    Description = "Re-run the last failed run (or the run run_id names), reusing staged data where " +
                        "safe. approved_plan: as for pz_run.",
                }));
            tools.Add(McpServerTool.Create(
                (string? run_id = null) => ExecutionTools.RunResults(projectDir, run_id, pz),
                new McpServerToolCreateOptions
                {
                    Name = "pz_run_results",
                    Description = "Full structured results for a run id (default: latest).",
                }));
        }

        // The data tools put rows of the project's data in the agent's context (and its model provider's),
        // which a run does not: a capability of its own, so an operator can let an agent author, or even run,
        // without letting it read the data.
        if (allowData)
        {
            tools.Add(McpServerTool.Create(
                (string node, CancellationToken ct, string? run_id = null, bool fresh = false, int? limit = null,
                        int? slice = null, JsonElement? vars = null) =>
                    DataTools.PreviewAsync(
                        projectDir, node, run_id, fresh, limit, slice, ToVarsJson(vars), pz, ct),
                new McpServerToolCreateOptions
                {
                    SchemaCreateOptions = VarsSchema,
                    Name = "pz_preview",
                    Description = "A small redacted sample of one source or pipeline node (see pz_compile for names): " +
                        "columns with types, rows, total_rows. By default reads a finished run's staging (run_id, " +
                        "default the latest run); fresh=true computes the node now from a slice of each source " +
                        "(never writes a sink or state). limit: rows, 1-500 (default 50). slice (fresh only): rows " +
                        "read per source, 1-100000 (default 1000). vars (fresh only): var overrides. Rows enter " +
                        "your context: ask for what you need.",
                }));
            tools.Add(McpServerTool.Create(
                (string sql, CancellationToken ct, string? run_id = null, int? limit = null) =>
                    DataTools.StagingQueryAsync(projectDir, sql, run_id, limit, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_staging_query",
                    Description = "Run one read-only SELECT over a finished run's staged tables, named staging.<name> " +
                        "(`select * from duckdb_tables()` lists them). run_id: the run (default the latest). " +
                        "limit: rows, 1-500 (default 50); truncated says whether more existed. Anything but one " +
                        "SELECT is refused. A query cannot mask redacted columns, so it is refused (PZ0612) for any " +
                        "run in which a node has a `redact: true` column; use pz_preview for those nodes.",
                }));
            tools.Add(McpServerTool.Create(
                (string node, CancellationToken ct, string? run_id = null, string? column = null, int? history = null) =>
                    DataTools.ProfileAsync(projectDir, node, run_id, column, history, pz, ct),
                new McpServerToolCreateOptions
                {
                    Name = "pz_profile",
                    Description = "A node's data profile as a finished run recorded it: row count and per-column null " +
                        "counts, and for a node declared `profile: full` also min, max, approximate distinct count, mean, " +
                        "median and the most frequent values of low-cardinality columns. Only nodes that opted in " +
                        "(`profile:` on the node, or profile.default in project.yml) have one. run_id: the run (default " +
                        "the latest). column: narrow to one column. history: also list the node's profile in that many " +
                        "earlier runs (0-50) with the change against the run before. min, max and frequent values are " +
                        "withheld for `redact: true` columns, and a run with any withheld column is answered with counts only.",
                }));
        }

        return new McpServerOptions
        {
            ServerInfo = new() { Name = "pz", Version = typeof(PzMcpServer).Assembly.GetName().Version?.ToString() ?? "0.0.0" },
            // Every tool answers detailed invalid-params errors for argument-shape mistakes instead of
            // the SDK binder's generic text — see ArgumentValidatingTool.
            ToolCollection = [.. tools.Select(tool => new ArgumentValidatingTool(tool))],
        };
    }

    /// <summary>The raw JSON text of an optional <c>vars</c> argument: null when absent or JSON null; anything
    /// but an object is an argument error, answered like the other malformed-object arguments.</summary>
    private static string? ToVarsJson(JsonElement? vars)
    {
        if (vars is not { } value || value.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            return null;
        }

        if (value.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException($"'vars' must be a JSON object, got {value.ValueKind}.", nameof(vars));
        }

        return value.GetRawText();
    }

    /// <summary>Converts the wire-level JSON object a client sends for a tool's <c>connection</c>
    /// parameter into the closed value shape every downstream consumer (CanonicalYaml,
    /// ConnectorConfigValidator's JSON-Schema evaluation) expects: <see cref="Dictionary{TKey,TValue}"/>/
    /// <see cref="List{T}"/> containers and long/double/bool/string/null scalars -- the same shape
    /// <c>Pz.Core.Loading.YamlMapper</c> itself produces, never a boxed <see cref="JsonElement"/>. A JSON
    /// integer that fits in a <see langword="long"/> stays a <see langword="long"/> (matching the YAML
    /// loader's own int-vs-double split); anything larger becomes a <see langword="double"/>.</summary>
    private static Dictionary<string, object?> ToConnectionOptions(JsonElement connection)
    {
        if (connection.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException(
                $"'connection' must be a JSON object, got {connection.ValueKind}.", nameof(connection));
        }

        return ToDictionary(connection);
    }

    /// <summary>Same conversion as <see cref="ToConnectionOptions"/>, but for the entity tools' optional
    /// <c>read</c>/<c>write</c> parameters: an absent or JSON-null argument becomes
    /// <see langword="null"/> (the "omit this half of the entity block" signal) rather than an error.</summary>
    private static Dictionary<string, object?>? ToConnectionOptionsOrNull(JsonElement? element)
    {
        if (element is not { } value || value.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            return null;
        }

        if (value.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException(
                $"'read'/'write' must be a JSON object, got {value.ValueKind}.", nameof(element));
        }

        return ToDictionary(value);
    }

    private static object? ToValue(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Object => ToDictionary(element),
        JsonValueKind.Array => element.EnumerateArray().Select(ToValue).ToList(),
        JsonValueKind.String => element.GetString(),
        JsonValueKind.Number => element.TryGetInt64(out var l) ? l : element.GetDouble(),
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        _ => throw new ArgumentException($"unsupported JSON value kind: {element.ValueKind}"),
    };

    internal static Dictionary<string, object?> ToDictionary(JsonElement element)
    {
        var result = new Dictionary<string, object?>();
        foreach (var property in element.EnumerateObject())
        {
            result[property.Name] = ToValue(property.Value);
        }

        return result;
    }
}
