namespace Pz.Core.Validation;

public static class PzErrorCode
{
    // 01xx load, 02xx semantic, 030x connector host/registry, 031x native path, 032x restore/lock,
    // 033x connectivity, 034x authoring surface (semantic), 035x-036x connector hosting, 04xx SQL,
    // 05xx runtime, 051x data checks, 06xx MCP server — the authoring/verification tools exposed
    // over the Model Context Protocol. PzErrorCatalog derives each code's area from this range, and its
    // description from the comment directly above the const (a blank line ends that comment).

    // A YAML file is malformed or has the wrong shape: a syntax error, a missing required field, a value
    // that is not the mapping/list/scalar the key expects, or an unknown key. The message names the file
    // and key; fix the YAML as the hint shows.
    // Fix: Correct the YAML at the file and key the message names, as the hint shows.
    // Retryable: no
    public const string YamlShape = "PZ0101";
    // --vars: raw JSON text failed to parse, or parsed to something other than a JSON object.
    // Fix: Pass `--vars` a JSON object, for example `--vars '{"day": "2026-01-01"}'`.
    // Retryable: no
    public const string VarsInvalid = "PZ0102";
    // A `${VAR}` or env('VAR') reference names an environment variable that is not set. Set it before
    // running pz, or remove the reference.
    // Fix: Set the environment variable before running pz, or remove the reference.
    // Retryable: no
    public const string UndeclaredEnvVar = "PZ0103";
    // A pipeline's Scriban template failed to parse or render: a syntax error, a function outside the
    // sandbox, an unknown variable, or a source()/sink() call split across lines.
    // Fix: Correct the template at the line the message names; keep each source()/sink() call on one line.
    // Retryable: no
    public const string TemplateError = "PZ0104";
    // Two names that must be unique collide: pipeline files whose stems match (case-insensitively), or
    // two datasets that stage to one relation. Rename one.
    // Fix: Rename one of the colliding pipeline files or datasets.
    // Retryable: no
    public const string DuplicateName = "PZ0110";
    // A sidecar pipelines/configs/*.yml names a pipeline that has no .sql file. Fix its `pipeline:` key
    // or remove the sidecar.
    // Fix: Point the sidecar's `pipeline:` key at an existing .sql pipeline, or delete the sidecar.
    // Retryable: no
    public const string SidecarUnknownPipeline = "PZ0111";
    // An `input:` key was given to a sink. A sink has no input binding: the pipeline whose SQL carries
    // `INSERT INTO {{ sink('<connection>', '<entity>') }}` IS the input. Remove the key.
    // Fix: Remove `input:` from the sink; the pipeline with `INSERT INTO {{ sink(...) }}` feeds it.
    // Retryable: no
    public const string RemovedInputField = "PZ0112";
    /// <summary>A sidecar check definition is invalid: unknown type, missing/malformed per-type
    /// options, or unknown option keys.</summary>
    // Fix: Correct the check the message names: use a known check type and only the options it takes.
    // Retryable: no
    public const string InvalidCheck = "PZ0113";
    // project.yml's `engine:` block is malformed: not a mapping, or an option (threads, memory, force_universal,
    // and so on) is not of the type or range it expects. The message names the option and what it must be; fix the value.
    // Fix: Correct the `engine:` option the message names in project.yml.
    // Retryable: no
    public const string InvalidEngineConfig = "PZ0120";
    // A `retry:` block (connection, entity read/write side, or call site) is malformed: shape, bounds, or
    // an unparseable duration. One code for the whole block, mirroring InvalidEngineConfig's granularity.
    // Fix: Correct the `retry:` block the message names: its shape, its bounds, or its duration (for example `30s`).
    // Retryable: no
    public const string RetryConfigInvalid = "PZ0121";
    // A connection's `max_concurrency:` is malformed (not an integer, or < 1), or is given on an entity
    // or call, where it does not apply. One code for the whole check, mirroring RetryConfigInvalid's
    // granularity.
    // Fix: Set `max_concurrency:` to an integer of 1 or more, on the connection only.
    // Retryable: no
    public const string ConcurrencyConfigInvalid = "PZ0122";
    // project.yml's top-level `retention:` is malformed -- a scalar outside the off-set
    // (off/false/no), or a map whose keep_last is missing, non-integer, or < 1. One code for the
    // whole block, mirroring InvalidEngineConfig's granularity. keep_last: 0 is deliberately an error
    // and not "sweep everything": automatic retention must never be able to delete the staging DB of
    // the run that just finished (`pz clean --keep-last 0` remains the explicit human act).
    // Fix: Set `retention:` to off, or to a mapping with `keep_last:` of 1 or more. Use `pz clean --keep-last 0` to remove every run by hand.
    // Retryable: no
    public const string RetentionConfigInvalid = "PZ0123";
    /// <summary>project.yml's `state:` block is malformed, names an unknown backend, or sets
    /// backend-specific keys under <c>backend: local</c> — refused rather than ignored, per the
    /// fail-loudly rule.</summary>
    // Fix: Correct the `state:` block in project.yml: name a known backend and give only the keys that backend takes.
    // Retryable: no
    public const string StateBackendConfigInvalid = "PZ0124";

    /// <summary><c>state.connection</c> names a connection absent from connections.yml or one whose
    /// connector is not sqlserver; or a non-local backend resolved with no credentials from either the
    /// named connection or PZ_STATE_CONNECTION_STRING.</summary>
    // Fix: Point `state.connection` at a sqlserver connection in connections.yml, or set PZ_STATE_CONNECTION_STRING.
    // Retryable: no
    public const string StateConnectionInvalid = "PZ0125";
    // project.yml's top-level `on_source_drift:` is not one of ignore/warn/fail. Mirrors
    // RetentionConfigInvalid/InvalidEngineConfig's granularity -- one code for the whole key. The
    // loader still resolves the key to DriftPolicy.Ignore on this path (the aggregate-errors
    // convention: this error never blocks the rest of project.yml from being parsed).
    // Fix: Set `on_source_drift:` in project.yml to ignore, warn or fail.
    // Retryable: no
    public const string DriftPolicyInvalid = "PZ0126";
    // `pz schema accept`: a named `<connection>.<entity>` argument does not resolve to a SourceLoad in
    // the latest run carrying a recorded `observed_schema` -- either the name matches no contract-less
    // SourceLoad in the current project's dag at all, or it does but the latest run's node carries no
    // `observed_schema` (the dataset is under `on_source_drift: ignore`, is a `columns:` contract
    // dataset the gate never DESCRIBEs, or -- the known warn+retry-reuse edge -- the latest run reused
    // a previously-staged SourceLoad and therefore carries `Observed = null` for it even though drift
    // was reported on an earlier run).
    // Fix: Name a `<connection>.<entity>` whose latest run recorded an observed schema: set `on_source_drift: warn` or `fail`, run, then `pz schema accept` again.
    // Retryable: no
    public const string SchemaAcceptTargetInvalid = "PZ0127";
    // `pz init` was pointed at a path that is a file, or at a directory that already has content. Run it against a new or
    // empty directory, or clear the target first; init never overwrites.
    // Fix: Run `pz init` against a new or empty directory.
    // Retryable: no
    public const string InitTargetNotEmpty = "PZ0130"; // `pz init`: target directory exists and is not empty
    // `pz init --template` names a template that is not built in, or a catalog template whose files are not embedded in this
    // build. Pick an id from `pz init --list-templates`; the embedded case is a packaging bug to report.
    // Fix: Pick a template id from `pz init --list-templates`. If a listed template fails this way, report it as a pz bug.
    // Retryable: no
    public const string InitTemplateUnknown = "PZ0131";   // `pz init --template`: no such template id
    // `pz init`: neither a name nor --list-templates was given, or both were. Two invocation shapes
    // are valid and anything else is this error, so the code covers the whole shape rather than just
    // the missing-name half.
    // Fix: Give `pz init` either a project name or `--list-templates`, not both and not neither.
    // Retryable: no
    public const string InitInvocationInvalid = "PZ0132";
    // A `${VAR}` reference inside an `entities: <e>: read:/write:` block: unlike connection-level
    // config, that block is never interpolated (see ConnectionsLoader), so the reference reaches the
    // connector as the literal, un-substituted text. A warning, not an error -- pz cannot tell a
    // deliberate literal option value that merely CONTAINS "${...}" text from an author's actual
    // env-var reference, so refusing outright would be wrong more often than it would be right.
    // Fix: Move the `${VAR}` reference to the connection-level config, which is interpolated, or ignore this warning if the text is meant literally.
    // Retryable: no
    public const string EnvRefNotInterpolatedInEntity = "PZ0133";
    // A sidecar pipelines/configs/*.yml's `materialization:` is not one of table/view/ephemeral --
    // e.g. dbt's `incremental`, or a near-miss like `ephemral`. Mirrors DriftPolicyInvalid/
    // RetentionConfigInvalid's granularity: one code for the whole enum check.
    // Fix: Set `materialization:` to table, view or ephemeral.
    // Retryable: no
    public const string MaterializationInvalid = "PZ0134";
    // A `*.yaml` file sits where pz only ever looks for `*.yml` (project.yml, connections.yml,
    // pipelines/configs/*.yml) -- silently never loaded. A warning, not an error: the file might be
    // unrelated to pz entirely (a CI config, a k8s manifest) and pz cannot tell intent from a bare
    // extension, only flag the ambiguity.
    // Fix: Rename the file to `.yml` if pz should load it; otherwise ignore this warning.
    // Retryable: no
    public const string YamlExtensionIgnored = "PZ0135";
    // A pipeline's file stem or a connection's name is not a legal unquoted DuckDB identifier
    // ([A-Za-z_][A-Za-z0-9_]*), or a connection name contains "__" -- the literal separator
    // StagingName.ForSourceLoad splices between a connection and an entity name
    // (src_<connection>__<entity>), interpolated raw (never folded) on the connection side. Either
    // shape reaches `staging.<name>`/`src_<connection>__...` unescaped, so a bad one is a load-time
    // DuckDB parse error today instead of a diagnosable PZ code. See Pz.Core.Model.PzIdentifier, shared
    // by the MCP pz_write_pipeline tool so an agent-authored name cannot pass this check at authoring
    // time only to fail it at the next load.
    // Fix: Rename the pipeline file or connection to letters, digits and underscores, not starting with a digit; a connection name must not contain `__`.
    // Retryable: no
    public const string InvalidIdentifierName = "PZ0136";
    // A source()/sink() kwarg (or a YAML-declared read/write option) has a value CanonicalJson cannot
    // hash into a node's content-addressed id -- e.g. a type with no obvious lossless JSON form.
    // CanonicalJson itself supports every type a real kwarg can produce today (string/bool/number,
    // including BigInteger/decimal/date, and nested lists/mappings); this is the backstop for
    // whatever remains unsupported, so it fails as a coded, aggregated compile error naming the
    // KWARG and the FILE -- never the value (secret hygiene) -- instead of an unhandled
    // NotSupportedException crashing the compile. Its own code because PZ0104 (TemplateError) is
    // already taken by the render-time catch, which this is not -- CanonicalJson.Serialize runs
    // during DagCompiler's node-building, after rendering has already succeeded.
    // Fix: Change the option the message names to a string, number, boolean, list or mapping value.
    // Retryable: no
    public const string UnsupportedOptionValue = "PZ0137";

    /// <summary>A typed var is wrong: its declaration (an unknown <c>type</c>, a missing <c>default</c>, an
    /// <c>options</c> list that is not a list), or a value (the default, or a <c>--vars</c> override) that is not of the
    /// declared type or not one of its <c>options</c>. A string that spells a value of the type is accepted
    /// (<c>"10"</c> for an integer).</summary>
    // Fix: Give the var a value of its declared type (and one of its options), or fix the declaration.
    // Retryable: no
    public const string VarTypeInvalid = "PZ0138";

    /// <summary>An intent key is malformed: a <c>description:</c> that is not plain text or is longer than 2000
    /// characters, an empty or non-text <c>owner:</c>, a <c>pii:</c> that is not true or false, or a malformed
    /// project.yml <c>docs:</c> block (<c>title</c> text, <c>intro</c> a project-relative markdown file that
    /// exists). Intent is documentation, never evaluated as a template and never part of a NodeId; the message
    /// names the file, the key and the limit. Fix the value as the hint shows.</summary>
    // Fix: Correct the intent key the message names so it fits the stated limit.
    // Retryable: no
    public const string IntentInvalid = "PZ0150";

    /// <summary>Warning. One <c>columns:</c> list mixes entries with a <c>type:</c> and entries without. A column
    /// entry without a type is documentation only, and a type there is documentation too, never a contract: a
    /// contract is declared under the entity's <c>read: columns:</c>. Next step: give every entry a type, or none,
    /// and declare the contract under <c>read:</c>.</summary>
    // Fix: Give every entry of the `columns:` list a type, or none; declare a contract under the entity's `read: columns:`.
    // Retryable: no
    public const string ColumnIntentMixedTyping = "PZ0151";

    /// <summary><c>pz docs --check-coverage</c> found node or column documentation below the <c>--min</c>
    /// percentage: nodes without a description, or columns of documented nodes without one. The message names the
    /// coverage and the first undocumented items. Next step: add <c>description:</c> to the sidecars and entities it
    /// names, or lower <c>--min</c>.</summary>
    // Fix: Add `description:` to the nodes and columns the message names, or lower `--min`.
    // Retryable: no
    public const string DocsCoverageBelowMinimum = "PZ0152";
    // A ref(), source() or sink() names a pipeline or connection that does not exist (also raised for a
    // malformed source() call). The hint offers the nearest declared name.
    // Fix: Correct the name in the ref(), source() or sink() call to a declared pipeline or connection; the hint offers the nearest one.
    // Retryable: no
    public const string UnresolvedRef = "PZ0201";
    // The ref() graph between pipelines contains a cycle; the message lists it. Remove or redirect one ref().
    // Fix: Remove or redirect one ref() in the cycle the message lists.
    // Retryable: no
    public const string Cycle = "PZ0202";
    // PZ0203 (was SinkInputMissing: a YAML `input:` that matched no pipeline/source dataset) is
    // retired -- YAML `input:` binding was removed entirely (inline `INSERT INTO {{ sink(...) }}` is
    // the sole load path), so the code is unreachable. The number is not reallocated.
    // An ephemeral pipeline refs another ephemeral pipeline. Ephemerals are inlined one level deep;
    // materialize one of them as table/view.
    // Fix: Materialize one of the two ephemeral pipelines as table or view.
    // Retryable: no
    public const string EphemeralChain = "PZ0204";
    // An ephemeral pipeline declares checks. It produces no node for them to depend on; materialize it
    // as table/view or remove the checks.
    // Fix: Materialize the pipeline as table or view, or remove its checks.
    // Retryable: no
    public const string ChecksOnEphemeral = "PZ0205";
    // Inline sink binding: an output is bound by exactly one pipeline's sink() call.
    // Fix: Write the output from one pipeline only; point the other pipelines at a different entity.
    // Retryable: no
    public const string SinkBindingConflict = "PZ0206"; // multiple pipelines claim one output (ERROR)
    // Retired (was: an output declared in a sink's `outputs:` that no pipeline's `INSERT INTO
    // {{ sink(...) }}` targets, a non-blocking orphan-output WARNING). An output now exists precisely
    // because a sink() call site declared it, so it cannot be declared without a writer. The number is
    // not reallocated.
    // Fix: Nothing to do: pz no longer raises this code.
    // Retryable: no
    public const string SinkOutputUnbound = "PZ0207";
    // An inline `INSERT INTO {{ sink(...) }}` is unusable: the pipeline is ephemeral (no node for the sink to depend on), or it
    // binds the same sink output more than once. Make the pipeline non-ephemeral, and list each sink output at most once.
    // Fix: Materialize the pipeline as table or view, and list each sink output at most once.
    // Retryable: no
    public const string InvalidSinkCall = "PZ0208";     // malformed sink() call (see DagCompiler)
    // A sink with `strategy: merge` declares no `keys:`. Merge matches rows by key columns, so name at least one in the
    // sink() call or the entity's write: block.
    // Fix: Add `keys:` to the sink() call or to the entity's `write:` block.
    // Retryable: no
    public const string MergeRequiresKeys = "PZ0209";   // `strategy: 'merge'` output declares no keys:
    // A node selector names nothing: a `pz run`/`pz plan` flow name or `--select` expression, or the node `pz preview`
    // was given, matches no node. Pick a node name from `pz ls`.
    // Fix: Use a node name from `pz ls`, or fix the flow name or `--select` expression.
    // Retryable: no
    public const string SelectorNoMatch = "PZ0210";
    // A sink declares `keys:` but its strategy is not `merge`. Keys only apply to merge; remove them, or set
    // `strategy: merge`.
    // Fix: Remove `keys:`, or set `strategy: merge`.
    // Retryable: no
    public const string KeysWithoutMerge = "PZ0211";    // non-merge output declares keys:
    // An incremental source's cursor column is unusable: it is not in the dataset's `columns:` contract, or its type cannot
    // serve as a cursor. Declare the column with one of the allowed cursor types, or pick another cursor.
    // Fix: Declare the cursor column in the dataset's `columns:` with type int, bigint, decimal, date or timestamp, or pick another cursor.
    // Retryable: no
    public const string CursorInvalid = "PZ0212";       // incremental cursor missing from, or mistyped in, a declared columns: contract
    // A dataset's bounded-window config (max_window/initial/until) violates a semantic rule — missing
    // initial, undeclared cursor type, form/type mismatch, until <= initial, or query-mode. One code
    // for the family, mirroring CursorInvalid's granularity.
    // Fix: Correct the `sync:` window setting the message names: declare `initial:` and the cursor's type, and keep `until:` after `initial:`.
    // Retryable: no
    public const string WindowConfigInvalid = "PZ0213";
    // An incremental dataset structurally feeds a `strategy: append` sink output that has not declared
    // `duplicates: accept` — append delivery is at-least-once (duplicate windows: `pz run` after
    // a partial failure, a failed watermark persist, a partial --select, a reuse-fallback retry), so
    // the combination requires recorded consent.
    // Fix: Add `duplicates: accept` to the append output, or write it with `strategy: merge`.
    // Retryable: no
    public const string IncrementalAppendUnacknowledged = "PZ0214";
    // Bare `pz run` on a project whose DAG has 2+ disjoint connected components ("independent flows")
    // — running everything must be said out loud (`--all`, a flow name, or --select) once a project
    // holds more than one flow.
    // Fix: Run `pz run --all`, name a flow, or pass `--select`.
    // Retryable: no
    public const string MultiFlowNeedsSelection = "PZ0215";
    // Positional flow names, --select, and --all are mutually exclusive selection mechanisms on
    // `pz run`/`pz plan`.
    // Fix: Use only one of: flow names, `--select`, or `--all`.
    // Retryable: no
    public const string SelectionConflict = "PZ0216";
    // DagCompiler validation of date-templated dataset paths: `path` has date tokens
    // ({yyyy}/{MM}/{dd}/{HH}/{mm}) but the dataset declares no `sync: {mode: incremental}` cursor, or the
    // declared cursor type is not date/timestamp -- there is nothing to substitute the tokens from at extraction time.
    // Fix: Declare `sync: {mode: incremental}` with a date or timestamp cursor, or remove the date tokens from `path`.
    // Retryable: no
    public const string TemplatedPathCursorInvalid = "PZ0217";
    // The path's token sequence itself is malformed (unknown token, or not a contiguous coarse->fine
    // run) -- delegates to PathTemplate.Validate, re-raised here as an aggregated compile error naming
    // the source file/dataset.
    // Fix: Use only the tokens {yyyy}, {MM}, {dd}, {HH} and {mm} in `path`, in order from coarse to fine with none skipped.
    // Retryable: no
    public const string TemplatedPathTokensInvalid = "PZ0218";
    // DagCompiler validation of a partitioned sink output's DECLARATION: `partition_by:` must name a
    // column or a list of columns, and must agree with `path:`. Calendar tokens in the path are pz's own
    // layout rule -- one timestamp column rendered into a folder -- so tokens with no partition_by have
    // no column to substitute from, and tokens with several columns have no way to choose. partition_by
    // WITHOUT tokens is not refused here: a format that records its own partitioning (Delta, Iceberg,
    // Hive-layout parquet) is correct as written, and whether the connector can honour it is PZ0314's
    // capability question, which needs the connector instance the compiler does not have. Whether a
    // named column EXISTS is likewise not checked here -- OutputDef carries no declared column set at
    // compile time, so that is deferred to the runtime write session; PZ0220 is reserved for it and
    // intentionally unclaimed here.
    // Fix: Set `partition_by:` to a column or a list of columns; when `path:` has calendar tokens, name exactly one timestamp column.
    // Retryable: no
    public const string PartitionedOutputConfigInvalid = "PZ0219";
    // A date-templated `path` whose dataset does not declare a bounded window (`initial:` +
    // `max_window:`, mirroring PZ0213's notion of "bounded") -- cover pruning needs both watermark
    // bounds stamped on every run, including the first, which only a bounded window guarantees. Only
    // fires once the cursor is confirmed date/timestamp (see TemplatedPathCursorInvalid) -- one root
    // cause, one error.
    // Fix: Give the dataset a bounded window: add `initial:` and `max_window:` to its `sync:` block.
    // Retryable: no
    public const string TemplatedPathWindowRequired = "PZ0221";
    // A source dataset's `files_per_partition` option (coalesces N consecutive matched blobs into one
    // partition, amortizing per-file overhead for many-tiny-files Azure datasets) must be a positive
    // integer when present -- a non-integer value or one <= 0 is rejected here so the connector never
    // has to guess a fallback at run time.
    // Fix: Set `files_per_partition` to a positive integer, or remove it.
    // Retryable: no
    public const string FilesPerPartitionInvalid = "PZ0222";
    // A non-ephemeral pipeline that neither loads to a sink (no INSERT INTO) nor is consumed by any
    // ref() -- computes a result nothing uses. A WARNING, not an error: a legitimate work-in-progress
    // state (inspecting intermediate data). See PzWarning.
    // Fix: Load the pipeline into a sink, ref() it from another pipeline, or delete it; ignore this warning while the work is in progress.
    // Retryable: no
    public const string DeadLeafPipeline = "PZ0223";
    // Watermark expressions in pipeline SQL. A pipeline's `watermark(source, dataset)`
    // comparison could not be recognized, or resolved to a table that doesn't trace to the claimed
    // dataset (e.g. a ref()'d pipeline table), or the cursor type could not be determined from the
    // source's declared columns contract, or another structural violation. The error message names the
    // pipeline file/reason; next step is to check the shape against the one recognized pattern
    // (<cursor column> > or >= <expression containing watermark()>).
    // Fix: Rewrite the comparison as `<cursor column> > {{ watermark(...) }}` (or `>=`) on a column of the source dataset itself.
    // Retryable: no
    public const string UnrecognizedWatermarkExpression = "PZ0224";
    // WatermarkInference's per-dataset fold: the dataset has BOTH a declared
    // `sync: {mode: incremental}` AND a SQL watermark() declaration ("either/or"; a windowed incremental,
    // i.e. `max_window` set, hits this case too -- its own more specific "windowed backfill is
    // YAML-only" message takes precedence, still just one PZ0225). Fires only after UnrecognizedWatermarkExpression passes (PZ0224 doesn't block further
    // analysis). Recognized comparisons disagreeing on the cursor column ACROSS pipelines is not
    // represented here: PZ0349 refuses a source read by more than one pipeline.
    // Fix: Keep one declaration: either the YAML `sync: {mode: incremental}` or the SQL watermark() comparison.
    // Retryable: no
    public const string ConflictingIncrementalDeclaration = "PZ0225";
    // PZ0226 (was InconsistentIncrementalConsumers) is retired: the condition needed two readers of
    // one dataset, which PZ0349 now refuses outright. The number is not reallocated.

    // A pipeline's watermark() call names a source/dataset (e.g. watermark('crm','orders')),
    // and that dataset DECLARES a columns: contract, but the cursor column does not appear in it, or its
    // declared type falls outside the allowed set (int/bigint/decimal/date/timestamp). A contract prunes
    // reads to exactly its columns, so a cursor outside it would never be extracted. A dataset with NO
    // contract is legal -- its cursor type comes from the stored watermark at run time. Fires after
    // PZ0224 and PZ0225 pass (both check structural correctness ahead of the contract check).
    // Fix: Add the cursor column to the dataset's `columns:` contract with type int, bigint, decimal, date or timestamp.
    // Retryable: no
    public const string WatermarkCursorUndeclared = "PZ0227";
    // A source dataset is read by exactly one pipeline. Sharing is expressed by reading it once and
    // ref()-ing that pipeline, so the shared relation is a file the author wrote and can open. With one
    // reader, what a pipeline's SQL asks for IS what pz extracts, which is what makes ReadHints
    // projection/predicate pushdown decidable without cross-file inference. Raised in DagCompiler
    // before watermark inference, so the inference never has to reconcile two pipelines' declarations
    // for one dataset. Message lists every reading file sorted ordinally and shows the staging pipeline
    // to add. Counts pipelines, not references -- a self-join is one reader.
    // Fix: Read the source in one staging pipeline and ref() that pipeline from the others.
    // Retryable: no
    public const string SourceReadByMultiplePipelines = "PZ0349";
    // A watermark() comparison declares an UPPER bound on the cursor with no lower bound anywhere for
    // that dataset. A ceiling alone is a filter, not an increment -- the first run would advance the
    // watermark straight to it and every later run would extract nothing. A cursor filter with no
    // resume semantics belongs in the WHERE without a watermark() call, where it rides ReadHints as an
    // ordinary predicate.
    // Fix: Add a lower bound (`<cursor> > {{ watermark(...) }}`), or move the ceiling into a plain WHERE filter without watermark().
    // Retryable: no
    public const string WatermarkCeilingWithoutFloor = "PZ0351";
    // Retired (was: a sink output's `mode:` outside append/replace/merge). The write strategy is a sink()
    // keyword argument (or `write.strategy`), and both surfaces refuse one outside replace/append/merge
    // (PZ0334), so no OutputDef can reach DagCompiler carrying an unknown mode. Whether the target
    // connector supports a KNOWN mode is still the planner's PZ0324. The number is not reallocated.
    // Fix: Nothing to do: pz no longer raises this code.
    // Retryable: no
    public const string WriteModeUnknown = "PZ0228";
    // `sync: {mode: incremental}` + `cursor_order: desc` + `max_pages` -- a truncated descending crawl would advance
    // the MAX(cursor) watermark past unfetched rows, and no safe resume exists (advancing skips them;
    // not advancing re-fetches the same head forever). Refused at compile when declared; HttpPartition's
    // runtime guard covers the undeclared case.
    // Fix: Remove `max_pages`, or read with `cursor_order: asc`.
    // Retryable: no
    public const string DescendingCursorTruncatable = "PZ0229";
    // A non-ephemeral pipeline's name is, case-insensitively, the same staging relation name a
    // referenced SourceLoad stages to (src_<connection>__<entity>) -- the pipeline's `CREATE OR REPLACE
    // TABLE/VIEW staging.<name>` and the SourceLoad's landing would target the identical DuckDB relation,
    // each silently clobbering the other's result. Raised in DagCompiler stage 7, aggregated with the
    // dataset-vs-dataset staging collision (PZ0110) it sits beside.
    // Fix: Rename the pipeline so its name differs from `src_<connection>__<entity>`.
    // Retryable: no
    public const string PipelineNameCollidesWithStaging = "PZ0230";
    // Two watermark() comparisons for the same (source, dataset) name DIFFERENT cursor columns --
    // e.g. `updated_at > {{ watermark(s, e) }} and created_at < {{ watermark(s, e) }}` -- so the fold
    // has no single column to synthesize as the dataset's cursor. Total-or-error: refused rather than
    // silently taking whichever comparison the SQL AST reader happened to return first. Comparisons that
    // agree on the SAME column (a lower bound and a recognized ceiling, PZ0351) are unaffected.
    // Fix: Use the same cursor column in every watermark() comparison for the dataset.
    // Retryable: no
    public const string WatermarkCursorDisagreement = "PZ0231";
    // A pipeline's rendered SQL embeds `run_id`/`run_started_at` -- both change every run, so the
    // Pipeline NodeId (a hash of the rendered SQL text) changes every run too, defeating `pz retry`'s
    // node-id match against a prior run's results. Non-blocking WARNING, once per pipeline.
    // Fix: Remove `run_id` and `run_started_at` from the pipeline SQL so `pz retry` can reuse the node, or ignore this warning if the value is needed.
    // Retryable: no
    public const string RunIdentityInRenderedSql = "PZ0232";
    // A connector rejected its configuration, or cannot honour a declared option (for example a column `pointer` on a
    // connector that does not read JSON records). The message names the connection and option; fix the value in connections.yml.
    // Fix: Correct the option the message names in the connection's block in connections.yml.
    // Retryable: no
    public const string ConnectorConfigInvalid = "PZ0301";
    // A connector package the project requires is absent from the packages directory, or ships no pz.connector.json.
    // Run `pz restore`, or check the packages layout.
    // Fix: Run `pz restore`, then check that the package in .pz/packages ships a pz.connector.json.
    // Retryable: no
    public const string ConnectorPackageMissing = "PZ0304";
    // A node needs a connector that is not installed, or a hosted package registers a name that collides with a builtin or
    // with another package. Run `pz restore`, or rename the connector or remove the conflicting package.
    // Fix: Run `pz restore`; if two packages register the same connector name, remove one or rename the connector.
    // Retryable: no
    public const string ConnectorNotInstalled = "PZ0305";
    // A connector package's pz.connector.json is malformed (bad JSON, inverted protocol range), or its supported
    // connector protocol majors do not include the one this pz speaks. Upgrade pz, pin an older connector version, or fix the manifest.
    // Fix: Upgrade pz, or pin a connector version that supports this pz's protocol.
    // Retryable: no
    public const string ProtocolMismatch = "PZ0306";
    // A restored connector package declares no usable entry point for this host, so pz has nothing to launch. Rebuild or
    // reinstall the package for this platform with `pz restore`.
    // Fix: Run `pz restore` again, or use a package version built for this platform.
    // Retryable: no
    public const string NoConnectorEntryPoint = "PZ0307";
    // A native setup statement (CREATE SECRET, ATTACH, a motherduck token and the like) failed, or two motherduck
    // connections declare different tokens, which DuckDB accepts only before the first attach in a run. Check the connection's credentials; use one token per run.
    // Fix: Check the connection's credentials and that its target is reachable; use one motherduck token per run.
    // Retryable: depends
    public const string NativeSetupFailed = "PZ0311";
    // The connector supports only the native data path, but the config asks for something the universal path needs:
    // `files_per_partition` on a source, or `engine.force_universal`. Remove that option.
    // Fix: Remove `files_per_partition` from the source, or `engine.force_universal` from project.yml.
    // Retryable: no
    public const string NativePathRequired = "PZ0312";
    // A dataset declares max_window but its connector does not declare
    // ConnectorCapabilities.BoundedWindow — raised by the planner (never mid-run), because a connector
    // that ignores the bound silently extracts everything the window exists to prevent.
    // Fix: Remove `max_window` from the dataset, or use a connector that supports bounded windows.
    // Retryable: no
    public const string WindowCapabilityMissing = "PZ0313";
    // A dataset's `path` has date tokens, or a sink output declares `partition_by`, but the connector
    // does not declare the capability that would honour it -- raised by the planner (never mid-run),
    // mirroring WindowCapabilityMissing (PZ0313): DagCompiler's PZ0217/0218/0219/0221 already validated
    // the DECLARATION connector-agnostically, but only the planner has the connector instance and its
    // declared Capabilities, so this refusal must live here, not in DagCompiler. Which capability is
    // required follows from `path:`, because that is what says who owns the layout: calendar tokens mean
    // pz renders it (PathTemplating), no tokens mean the destination records its own partitioning
    // (ColumnPartitionedWrites).
    // Fix: Remove the date tokens from `path` or the `partition_by`, or use a connector that supports it.
    // Retryable: no
    public const string TemplatingCapabilityMissing = "PZ0314";
    // Two resume mechanisms declared for one dataset. Guards two conflicts the unified `sync:` block
    // does not rule out:
    //   1. WatermarkInference: a SQL `watermark()` declaration targeting a dataset that also declares
    //      `sync: {mode: auto}` or `{mode: cdc}` -- ordered cursor (SQL) vs. opaque token (YAML).
    //   2. ExecutionPlanner's per-node guard (feed-natural conflict): a cursor-incremental dataset (YAML
    //      `sync: {mode: incremental}` or SQL watermark()) on a connector that manages its OWN change feed
    //      for it (INaturalReadShapeSource resolves Feed, e.g. http `delta_pointer`) -- the ordered cursor
    //      and the connector's opaque token both claim to resume the read.
    // Fix: Keep one resume mechanism for the dataset: remove the SQL watermark() or change the `sync:` mode.
    // Retryable: no
    public const string SyncStateConflict = "PZ0315";
    // A `sync:` dataset on a connector that declares ConnectorCapabilities.PartitionedRead -- raised by
    // the planner (never mid-run, mirroring PZ0313/PZ0314), because a single opaque continuation token
    // cannot reconcile across N independent partition reads.
    // Fix: Remove `sync:` from the dataset, or use a connector that reads it without partitions.
    // Retryable: no
    public const string SyncPartitionedReadConflict = "PZ0316";
    // An instance declares rate_limit: but its connector does not declare
    // ConnectorCapabilities.GatedOperations -- raised by the planner (never mid-run, mirroring
    // PZ0313/PZ0314), because a connector that ignores the gate silently never paces.
    // Fix: Remove `rate_limit:` from the connection, or use a connector that supports it.
    // Retryable: no
    public const string PacingUnsupported = "PZ0317";
    // rate_limit: block is malformed, out of bounds, or declared on an entity or call (it is
    // connection-level only).
    // Fix: Correct the `rate_limit:` block the message names, and declare it on the connection only.
    // Retryable: no
    public const string RateLimitConfigInvalid = "PZ0318";
    // A connector declared StablePartitionIds but a planned partition lacks IIdentifiedPartition / has
    // an empty or duplicate id (run-time, returned NodeResult), or declared CheckpointableReads without
    // StablePartitionIds (planner-time, aggregated).
    // Fix: Report it to the connector's author: the connector's partition planning is wrong, not the project.
    // Retryable: no
    public const string PartitionIdentityInvalid = "PZ0319";
    // `pz restore` could not resolve or install a connector package: it is not found in any feed, or its dependencies fail
    // to resolve. Check the package id and version and your feeds (--feeds / PZ_FEEDS).
    // Fix: Check the package id and version and your feeds (`--feeds` or PZ_FEEDS), then run `pz restore` again.
    // Retryable: no
    public const string RestoreFailed = "PZ0320";
    // pz.lock.json no longer matches the project: a required package's version changed, a locked package is missing on
    // disk or fails its content hash, or the lock was restored for another runtime identifier. Run `pz restore` (`--update` to bump versions).
    // Fix: Run `pz restore`, or `pz restore --update` to take new versions.
    // Retryable: no
    public const string LockDrift = "PZ0321";
    // The project declares non-builtin connectors but there is no pz.lock.json. Run `pz restore` to resolve and lock them.
    // Fix: Run `pz restore` to resolve and lock the connector packages.
    // Retryable: no
    public const string LockMissing = "PZ0322";
    // NuGetResolver.ParseRequirementRange's floating-version-range rejection.
    // Fix: Pin the connector package to an exact version or a bounded range instead of a floating one such as `1.*`.
    // Retryable: no
    public const string FloatingVersionRejected = "PZ0323";

    // A sink output's write strategy (always one of replace/append/merge by this point) is not
    // supported by the target connector -- merge without the Merge capability, or replace without
    // ReplaceWrites. Raised by the planner (never mid-run, mirroring PZ0313/PZ0314/PZ0317) rather than
    // from BeginWriteAsync at run time.
    // Fix: Use a write strategy the target connector supports (the message names it), or another sink connector.
    // Retryable: no
    public const string WriteModeUnsupported = "PZ0324";
    // Two resolved packages provide the same lib/ or native/ file name, and both must be flattened into
    // one connector package's directory for the connector process to probe them. Raised by PackageMaterializer rather
    // than resolved by picking a winner: the flattening is a plain copy, so a "winner" is whichever
    // package enumeration reached last.
    // Fix: Pin package versions that do not ship the same file, or report the clash to the connector's author.
    // Retryable: no
    public const string PackageAssetCollision = "PZ0325";
    // A file under .pz/packages no longer has the content pz.lock.json recorded for it (modified,
    // truncated or replaced after restore). Raised by DriftChecker at load; the next step is a plain
    // 'pz restore', which reinstalls it from the locked package.
    // Fix: Run `pz restore` to reinstall the locked package.
    // Retryable: no
    public const string PackageContentMismatch = "PZ0326";
    // A locked package downloaded during a pinned restore hashes differently from what pz.lock.json
    // recorded: the same version was republished or the feed's copy was tampered with. Raised by
    // NuGetResolver; the next step is 'pz restore --update' once the new content is trusted.
    // Fix: Find out why the package content changed; once you trust it, run `pz restore --update`.
    // Retryable: no
    public const string LockedPackageChanged = "PZ0327";
    // An exception escaped every coded restore surface while contacting a feed: unreachable (DNS,
    // connection refused, timeout) or one that refused the request (HTTP 401/403). Raised by
    // RestoreFailureMapper around NuGetResolver's calls; never echoes the triggering exception's raw
    // message, since a feed URL or NuGet's own wrapped text can carry a credential or SAS token.
    // Fix: Check that the feed is reachable from this host and that its credentials are valid, then run `pz restore` again.
    // Retryable: depends
    public const string RestoreFeedUnreachable = "PZ0328";
    // An exception escaped every coded restore surface while reading or writing under .pz: permission
    // denied, disk full, a file locked by another process. Raised by RestoreFailureMapper around
    // PackageMaterializer's local I/O.
    // Fix: Check permissions and free space under .pz, and close any process holding its files, then run `pz restore` again.
    // Retryable: depends
    public const string RestoreDiskFailure = "PZ0329";
    // NOTE: Pz.PackageManagement cannot reference Pz.Core (see RestoreException's doc comment), so every
    // PZ032x code above is ALSO duplicated as a bare string literal over there (NuGetResolver.cs,
    // RestoreException.cs, DriftChecker.cs comments). This registry is the source of truth for the
    // *value*, but nothing enforces the two staying in sync: one code must mean one error in both
    // places. Changing a PZ032x value here means grepping PackageManagement for the old literal too.
    // Fix: Check the connection's settings and credentials and that this host can reach what it points at; the message says when the failure was transient.
    // Retryable: depends
    public const string ConnectionCheckFailed = "PZ0330";
    // A source's schema differs from its accepted baseline (columns added, removed or retyped). Under `on_source_drift: fail`
    // the node fails; under `warn` it is reported. Run `pz schema accept` to take the new schema, or fix the source.
    // Fix: Run `pz schema accept` to take the new schema, or fix the source.
    // Retryable: no
    public const string SchemaDrift = "PZ0331";
    // A dataset declares a top-level `incremental:` block. Incremental reads are declared as
    // `sync: { mode: incremental, cursor: ... }`. The message carries the exact rewrite (the cursor
    // value, interpolated when parseable) so the fix is copy-pasteable.
    // Fix: Replace the `incremental:` block with `sync: { mode: incremental, cursor: ... }`, as the message shows.
    // Retryable: no
    public const string RetiredReadSurface = "PZ0332";
    // A sink declares `mode:`/`accept_duplicates:` or a `write:` wrapper directly. Write options are
    // `strategy`, `keys`, `duplicates` and `on_delete`, given as sink() keyword arguments or under an
    // entity's `write:` block.
    // Fix: Replace `mode:`, `accept_duplicates:` or `write:` with `strategy`, `keys`, `duplicates` and `on_delete` sink() arguments or an entity `write:` block, as the hint shows.
    // Retryable: no
    public const string RetiredWriteSurface = "PZ0333";
    // A dataset's `sync:` block is malformed -- not a mapping, missing/unknown `mode`,
    // `mode: incremental` missing `cursor`, `mode: cdc` missing/malformed cdc-specific sub-keys, or an
    // unknown sub-key under the resolved mode. One code for the whole block, mirroring
    // RateLimitConfigInvalid's granularity.
    // Fix: Correct the `sync:` block the message names: a mapping with a known `mode` and the keys that mode needs.
    // Retryable: no
    public const string SyncModeInvalid = "PZ0334";
    // A resolved read shape paired with a `write:` strategy the compile-time pairing matrix refuses.
    // Currently: an explicitly declared `sync: {mode: incremental}` dataset feeding
    // `write.strategy: replace` (DagCompiler.CheckDeliveryMatrices) -- discards previously loaded rows
    // every run, defeating the point of an ordered-cursor read.
    // Fix: Write the incremental dataset with `strategy: merge` or `append`, or read it in full.
    // Retryable: no
    public const string IncompatiblePair = "PZ0335";
    // A cdc-fed `write.strategy: merge` output has not declared `write.on_delete` -- deletes on the
    // source table need an explicit routing choice (delete/soft/ignore); there is no safe default.
    // Raised by DagCompiler.
    // Fix: Add `on_delete: delete`, `soft` or `ignore` to the output's write options.
    // Retryable: no
    public const string CdcConsentMissing = "PZ0336";
    // `write.on_delete` declared on an output that is not cdc-fed (no upstream `sync: {mode: cdc}`
    // dataset reaches it), or `on_delete: delete`/`soft` where the delete keys cannot be routed (a
    // multi-source upstream pipeline). Raised by DagCompiler.
    // Fix: Remove `on_delete` from an output no cdc dataset feeds, or feed the output from a single cdc source.
    // Retryable: no
    public const string CdcDeleteRouteInvalid = "PZ0337";
    // A `sync: {mode: cdc}` dataset's source connector does not declare
    // ConnectorCapabilities.ChangeCapture -- mirrors WindowCapabilityMissing/TemplatingCapabilityMissing
    // (PZ0313/PZ0314): the loader/DagCompiler validated the declaration syntax connector-agnostically,
    // but only the planner has the connector instance and its declared Capabilities. Two raise sites:
    // ExecutionPlanner (plan-time capability refusal, before any node runs) and, reusing the same code,
    // SourceLoadExecutor.CollapseCdcAsync at runtime (the landed _pz_op/_pz_lsn change-row contract, or
    // the connector's IChangeCapturePartition key-column reporting, is violated -- a landing-contract
    // failure the planner cannot see ahead of time).
    // Fix: Use a connector that supports change capture (postgres, sqlserver) or another sync mode; if the connector landed bad change rows, report it to its author.
    // Retryable: no
    public const string ChangeCaptureUnsupported = "PZ0338";
    // An `on_delete: delete`/`soft` output's sink connector does not declare
    // ConnectorCapabilities.ApplyDeletes (`on_delete: ignore` needs no capability). Raised by
    // ExecutionPlanner, mirroring ChangeCaptureUnsupported/PZ0338.
    // Fix: Use `on_delete: ignore`, or a sink connector that applies deletes.
    // Retryable: no
    public const string DeleteApplyUnsupported = "PZ0339";
    // At drain time, a cdc-fed merge output's declared merge `keys:` are missing from, or null in some
    // row of, the deletes relation -- there is nothing to route the delete by. Raised by
    // SinkWriteExecutor as a NodeResult failure, before the upsert drain starts.
    // Fix: Select the merge `keys:` columns, non-null, in the pipeline that feeds the output.
    // Retryable: no
    public const string CdcDeleteKeysUnavailable = "PZ0340";

    // An `outputs:` block was found. There are no per-target output profiles: each place is a
    // top-level connection, and write options are sink() keyword arguments (or an entity's `write:`
    // block). Loud and PZ-coded, following the PZ0332/PZ0333 precedent; the hint reconstructs the exact
    // call the block was equivalent to.
    // Fix: Replace the `outputs:` block with sink() keyword arguments or an entity `write:` block, as the hint shows.
    // Retryable: no
    public const string RetiredOutputsBlock = "PZ0347";

    // An entity name that cannot name anything -- empty, an empty dotted segment, or embedded
    // whitespace. Structural only, and deliberately connector-agnostic: see Pz.Core.Model.EntityName.
    // Fix: Correct the entity name: no empty dotted segment and no whitespace.
    // Retryable: no
    public const string EntityNameInvalid = "PZ0344";

    // `schema:`/`table:` are retired on BOTH sides -- the entity name carries its own qualification, so
    // the dataset key and sink()'s argument 2 are the single place an object is named. Loud and
    // PZ-coded, following the PZ0332/PZ0333/PZ0347 precedent.
    // Fix: Remove `schema:`/`table:` and put the qualification in the entity name, for example `dbo.orders`.
    // Retryable: no
    public const string RetiredEntityQualifier = "PZ0348";

    // An entity-side's options are declared in connections.yml AND at the call site. There is
    // deliberately no precedence rule to fall back on -- the whole point of two surfaces is that a
    // reader of one file sees the whole story for that entity-side.
    // Fix: Declare the entity's options in one place: connections.yml or the call site, not both.
    // Retryable: no
    public const string WriteSurfaceSplit = "PZ0341";

    // PZ0343 is retired before use: it would have refused two pipelines passing call-site write options
    // for one entity, but PZ0206 (SinkBindingConflict) already refuses two pipelines claiming one output
    // at all, whatever options each passes, so the condition cannot occur. The number is not reallocated.

    // A connector's ConnectionConfigSchema declares a property pz owns at connection level
    // (connector/entities/max_concurrency/rate_limit/retry). It could never receive that key, so the
    // connector is refused rather than silently starved of it.
    // Fix: Report it to the connector's author, or use a connector version that does not claim the key.
    // Retryable: no
    public const string ReservedConnectionKey = "PZ0345";

    // sources/ or sinks/ still present. One error per file, whose hint reconstructs that file as the
    // connections.yml block it becomes -- this is the first error such a project hits, so it carries the
    // whole migration for that file.
    // Fix: Move each file into connections.yml as the hint shows, then delete the sources/ and sinks/ directories.
    // Retryable: no
    public const string RetiredConnectionDirectory = "PZ0346";

    // project.yml declares `feeds:`. Feeds are host configuration (PZ_FEEDS / --feeds), not pipeline
    // authoring. Loud and PZ-coded, following the PZ0346/PZ0348 retired-surface precedent.
    // Fix: Remove `feeds:` from project.yml; set PZ_FEEDS or pass `--feeds` instead.
    // Retryable: no
    public const string FeedsRemoved = "PZ0352";

    /// <summary>A connector refused to build a native fragment because the config it was handed cannot
    /// produce one. Two shapes, one code, both directions: a declared <c>columns:</c> contract inconsistent
    /// with the file read (the localfiles csv positional-binding guard in <c>CsvSource.TryGetNativeScan</c>:
    /// <c>read_csv(..., columns = {...})</c> binds the contract to the file BY POSITION, so a declared order
    /// that disagrees with the actual header would silently load each column's values under a different
    /// name), and an entity or file the connector cannot address at all (<c>DuckDbSql.SplitEntity</c>'s
    /// three-part name; a duckdb read of a database file that does not exist). The connector reports it as a
    /// <c>PzConnectorException</c> out of <c>TryGetNativeScan</c>/<c>TryGetNativeCopy</c>; the planner
    /// catches it on both sides and attaches this code so it surfaces as an aggregated, exit-2 config error
    /// rather than an unexpected engine failure. Raised only for a node the run will execute: on a node
    /// outside the run's selection (plus ancestors) the refusal is recorded in the plan's reason and the
    /// run proceeds, so a same-project flow that writes the file can run before the flow that reads it.</summary>
    // Fix: Make the `columns:` contract follow the file's header order, or fix the entity or file path the message names.
    // Retryable: no
    public const string NativePathContractMismatch = "PZ0353";

    /// <summary>A process-hosted connector's <c>pz.connector.json</c> (or the host's own check of it)
    /// leaves this host with no usable entrypoint to spawn: an unrecognized <c>runtime</c> value, a
    /// <c>runtime: "process"</c> manifest with no <c>entrypoints</c> or none for the current RID (even
    /// after the RuntimeIdentifierGraph fallback walk), an entrypoint path the manifest names but that
    /// does not exist on disk, a manifest whose declared <c>runtime</c> disagrees with the out-of-process
    /// host that is trying to load it, or a <c>runtime: "process"</c> manifest with no <c>name</c>.
    /// Raised both by Pz.PackageManagement's <c>ManifestReader</c> (as a hardcoded literal — that
    /// assembly must not reference Pz.Core) and by
    /// <c>ProcessConnectorHost</c> itself; pinned by HostErrorCodeTests.</summary>
    // Fix: Run `pz restore` again, or use a connector package version that ships an entry point for this platform.
    // Retryable: no
    public const string ProcessEntrypointMissing = "PZ0354";

    /// <summary>Spawn of a process-hosted connector's executable failed at launch time (exec error,
    /// OSError, process did not start). Raised by the host spawn path; next step is to check the
    /// executable exists, is readable, and matches the target platform. Also raised earlier, before any
    /// spawn is attempted, when the temp directory a runless verb would host a control socket under
    /// (<c>ProcessSocketRoot</c>'s fallback) is itself too deep to leave room for the socket path -- the
    /// same "nothing a user could act on" failure a bind error from inside the child would otherwise be,
    /// but caught at the one point that can still name the cause (point TMPDIR/TEMP at a shorter
    /// directory).</summary>
    // Fix: Check that the connector executable exists, is executable and matches this platform (`pz restore` reinstalls it); if the message names TMPDIR, point TMPDIR/TEMP at a shorter directory.
    // Retryable: no
    public const string ConnectorSpawnFailed = "PZ0355";

    /// <summary>Handshake between host and a process-hosted connector failed: timeout waiting for the
    /// Hello message, malformed Hello body (not JSON or wrong schema), or mismatch between manifest
    /// (<c>ConnectorManifest</c>) and Hello (<c>ConnectorInfo</c>) — capability flag disagreement, or name
    /// disagreement. Raised by the host handshake phase; next step depends on which part failed (check
    /// logs, connector readiness, and manifest/compiled capability consistency).</summary>
    // Fix: Check the connector's log; run again if it timed out on a busy machine, otherwise reinstall it with `pz restore` or report it to the connector's author.
    // Retryable: depends
    public const string ConnectorHandshakeFailed = "PZ0356";

    /// <summary>Protocol violation from a process-hosted connector during data-plane operations: bad or
    /// reused data-plane ticket issued by the planner, or malformed Arrow IPC stream from the connector's
    /// WriteBatchAsync reply. Raised at data-plane read/write time; next step is to check connector logs
    /// and confirm connector and host ABI versions are compatible.</summary>
    // Fix: Check the connector's log and use a connector version compatible with this pz.
    // Retryable: no
    public const string ProtocolViolation = "PZ0357";

    /// <summary>A process-hosted connector's executable died unexpectedly during an operation that was in
    /// flight. Raised by the host when an I/O or serialization failure reveals the process exited; next
    /// step is to check the connector's exit code and stderr logs, and confirm connector stability under
    /// the dataset being processed.</summary>
    // Fix: Check the connector's exit code and stderr log; run again if the crash was a one-off, otherwise report it to the connector's author.
    // Retryable: depends
    public const string ConnectorDiedMidOperation = "PZ0358";

    /// <summary>Planner refused the native-scan tier for a dataset because a packaged DuckDB extension
    /// (loaded into DuckDB for native scans) is unsigned and the source connection does not declare
    /// <c>allow_unsigned_extensions: true</c>. Unsigned extensions are inherently risky (no signature
    /// verification); the explicit allow gates them. Raised by ExecutionPlanner; next step is to sign the
    /// extension, or add <c>allow_unsigned_extensions: true</c> to the source connection's YAML
    /// config.</summary>
    // Fix: Use a signed extension, or add `allow_unsigned_extensions: true` to the source connection.
    // Retryable: no
    public const string UnsignedExtensionRefused = "PZ0359";

    /// <summary>An external (non-builtin) connector package declares runtime <c>"dotnet"</c> (or ships
    /// no manifest, which means the same) — external connectors are hosted out of process only. In-proc
    /// loading would run third-party code with the engine's full privileges (every connection's
    /// credentials, the state store, the staging DB); the process host is the trust and crash boundary.
    /// Raised when the connector registry is built, aggregated over every offending package; next step
    /// is to use a connector published as a <c>runtime: "process"</c> (PCP) package, or a builtin.</summary>
    // Fix: Use a connector published as a `runtime: "process"` package, or a builtin connector.
    // Retryable: no
    public const string ExternalConnectorNotOutOfProcess = "PZ0360";

    /// <summary>A file-place connector (localfiles, s3, gcs, azureblob, sftp) was asked for a
    /// <c>format:</c> it does not support in that direction or on that tier: an unknown format name, a
    /// read-only format (avro) on a sink, a native-only format (xlsx, json <c>layout: array</c>) on a
    /// managed reader/writer such as sftp, or a multi-file read of a single-workbook format. The message
    /// names the dataset/output and the supported set; next step is to pick a supported format or a
    /// connector with a native tier.</summary>
    // Fix: Pick a format the connector supports in that direction, or a connector with a native tier for it.
    // Retryable: no
    public const string FileFormatUnsupported = "PZ0361";

    /// <summary>A format-scoped option (<c>delimiter</c>, <c>layout</c>, <c>sheet</c>, <c>header</c>) is
    /// invalid: declared on an entity of a format that does not admit it, or carrying a bad value (a
    /// multi-character delimiter, an unknown <c>layout</c>). Next step is to remove the option or fix its
    /// value; the message names the option, the format and the entity.</summary>
    // Fix: Remove the option the message names, or fix its value.
    // Retryable: no
    public const string FileFormatOptionInvalid = "PZ0362";

    /// <summary>A token-resumed dataset (feed-shaped, or <c>sync: {mode: cdc}</c>) sits on a connector
    /// whose read path is native-only (<see cref="Pz.Connectors.Abstractions.INativeOnlySource"/>). A
    /// native scan lands rows in one DuckDB statement without draining a partition, so it can never
    /// observe the sync-state token the dataset resumes from; a native-capable connector with an arrow
    /// path is simply routed to that path, but a native-only one has nothing to fall back to. Next step is
    /// a connector with an arrow read path, or a full or cursor-incremental read of the dataset.</summary>
    // Fix: Use a connector with an arrow read path, or read the dataset in full or by cursor.
    // Retryable: no
    public const string SyncStateNativeOnly = "PZ0363";

    // A connector's own ValidateAsync reported a non-blocking cross-field warning (e.g. sftp's
    // unpinned host_key_fingerprint) -- tier 3, offline, never fails `pz validate`. One generic code
    // for every connector's own free-text warning message, mirroring ConnectorConfigInvalid's role for
    // that same ValidateAsync call's Errors.
    // Fix: Change the setting the connector's warning names (for example pin sftp's `host_key_fingerprint`), or accept the warning.
    // Retryable: no
    public const string ConnectorConfigWarning = "PZ0364";

    /// <summary>A relative <c>path:</c>/entity-derived location, once resolved against the
    /// connection's <c>root:</c>, lands outside it (a <c>..</c> segment escapes). Raised by
    /// <c>Pz.Connectors.Toolkit.RootContainment</c>, which the localfiles/s3/gcs connectors call from
    /// their own <c>ResolvePath</c>/<c>ResolveOutputDir</c>/key-building — connector projects
    /// deliberately do not reference this project (see <see cref="NativePathRequired"/>/PZ0312's
    /// precedent), so this VALUE is ALSO duplicated there as a bare string literal; nothing enforces the
    /// two staying in sync. An ABSOLUTE <c>path:</c> is unaffected — it ignores the connection's
    /// location entirely, by design. Next step: use an absolute path, or fix <c>root:</c>.</summary>
    // Fix: Use an absolute `path:`, or fix `root:` so the path stays inside it.
    // Retryable: no
    public const string RootEscape = "PZ0365";

    /// <summary>An http connection with <c>auth.type: oauth2_refresh_token</c> got a token response carrying a
    /// <c>refresh_token</c> different from the configured one: the provider rotates refresh tokens. pz has no
    /// secret store to keep the new one, and the configured token may now be revoked, so the read fails
    /// permanently and the new access token is never used. Raised by
    /// <c>Pz.Connectors.Toolkit.Auth.OAuth2RefreshTokenAuthenticator</c>, which cannot reference this project,
    /// so the value is duplicated there as a bare literal. Next step: configure the provider for
    /// non-rotating refresh tokens, authorize again and update <c>auth.refresh_token</c>.</summary>
    // Fix: Configure the provider for non-rotating refresh tokens, authorize again and update `auth.refresh_token`.
    // Retryable: no
    public const string OAuth2RefreshTokenRotated = "PZ0366";

    /// <summary><c>variant:</c> on a read is not a list of column names, repeats a name, or names the
    /// read's incremental cursor (a cursor must stay a comparable column).</summary>
    // Fix: Make `variant:` a list of distinct column names that does not include the cursor.
    // Retryable: no
    public const string VariantConfigInvalid = "PZ0367";

    /// <summary>A <c>columns:</c> contract names a type that is not one: an unknown flat type, or a nested
    /// type that does not parse (<c>struct(a int</c>, <c>map(varchar[], int)</c>, <c>int[0]</c>). Reported for
    /// every such column at load, before any read.</summary>
    // Fix: Correct the column type the message names to a valid flat or nested DuckDB type.
    // Retryable: no
    public const string ColumnContractTypeInvalid = "PZ0368";

    /// <summary>A <c>profile:</c> declaration is malformed: not <c>true</c>/<c>false</c>/<c>basic</c>/<c>full</c> or a
    /// mapping, an unknown key, a mode other than basic or full, a <c>columns</c>/<c>exclude</c> that is not a list of
    /// names (or both given), or a <c>top_k</c>, <c>top_k_max_distinct</c>, <c>sample</c>, <c>timeout</c> or
    /// <c>max_rows</c> outside its range. Reported at load, before any read.</summary>
    // Fix: Correct the `profile:` key the message names: true, false, basic, full, or a mapping with valid keys and ranges.
    // Retryable: no
    public const string ProfileConfigInvalid = "PZ0369";

    /// <summary><c>pz profile</c> / <c>pz_profile</c> has no profile to show: the run, the node, the node's recorded
    /// profile (it did not opt in, or the run predates profiles) or the named column does not exist. Next step: declare
    /// <c>profile:</c> on the node and run again, or recompute from the run's retained staging with
    /// <c>--recompute</c>.</summary>
    // Fix: Declare `profile:` on the node and run again, or recompute from the run's staging with `--recompute`.
    // Retryable: no
    public const string ProfileUnavailable = "PZ0370";

    // DuckDB rejected a pipeline's rendered SQL in the dry compile (EXPLAIN/PREPARE): a syntax error, an unknown table,
    // column or function, or a type mismatch against the declared `columns:` contract. A function from a DuckDB extension needs `extensions:` in project.yml. Fix the SQL.
    // Fix: Correct the SQL at the location the message names; list a DuckDB extension it uses under `extensions:` in project.yml.
    // Retryable: no
    public const string SqlDryCompile = "PZ0401";

    /// <summary>An extension listed under project.yml's <c>extensions:</c> could not be installed or
    /// loaded -- a wrong name, no network, or a file DuckDB refuses. Reported for every listed extension
    /// before any node runs. Next step: check the name, or -- without internet access -- copy the
    /// extension file into DuckDB's extensions folder for this DuckDB version and platform.</summary>
    // Fix: Check the extension name and the network; offline, copy the extension file into DuckDB's extensions folder for this version and platform.
    // Retryable: depends
    public const string ExtensionLoadFailed = "PZ0402";

    /// <summary>Warning. A pipeline sidecar's <c>columns:</c> list marks <c>redact: true</c> a column the
    /// pipeline's dry-compiled output does not have, so the mark protects nothing in <c>pz preview</c> --
    /// usually a typo or a column renamed in the SQL. Checked only for pipelines tier 4 could
    /// dry-compile. Next step: fix the name in the sidecar's <c>columns:</c> list under
    /// <c>pipelines/configs/</c>, or remove the entry.</summary>
    // Fix: Correct the column name in the sidecar's `columns:` list under pipelines/configs/, or remove the entry.
    // Retryable: no
    public const string RedactedColumnNotInOutput = "PZ0403";

    /// <summary>Warning. A <c>columns:</c> entry of a pipeline sidecar or an entity documents (<c>description:</c>,
    /// <c>pii:</c>) a column the pipeline's dry-compiled output or the entity's declared contract does not have,
    /// so the note describes nothing, and a <c>pii: true</c> on it protects nothing. Usually a typo or a column
    /// renamed in the SQL; the message names the nearest column and carries a rename fix. Skipped when no schema is
    /// known for the node.</summary>
    // Fix: Rename the `columns:` entry to the column the message suggests, or remove it.
    // Retryable: no
    public const string ColumnIntentUnknownColumn = "PZ0404";
    // An internal error pz did not anticipate escaped to the CLI. This is a bug in pz, not in the project: report it at the
    // issue tracker, re-running with PZ_DEBUG=1 to include the stack trace.
    // Fix: Report it as a pz bug, with the output of a run under PZ_DEBUG=1.
    // Retryable: no
    public const string UnexpectedEngineFailure = "PZ0500";
    // A node failed without a more specific code. The run records the node and its error; the fix says whether to
    // resume with `pz retry` or run again with `pz run`.
    // Fix: When the cause was outside the project (a remote that was down, data that has since been corrected), run
    // `pz retry`. When the fix is an edit to the failing pipeline, run that flow again with `pz run`: an edited node is
    // a new node, so `pz retry` reports it as changed and leaves it to `pz run`.
    // Retryable: depends
    public const string NodeFailed = "PZ0501";
    // There is no run to read or retry: `pz retry` found nothing under .pz/runs, or a requested run id does not exist.
    // Run `pz run` first, or pass an existing run id.
    // Fix: Run `pz run` first, or pass an existing run id.
    // Retryable: no
    public const string NoPriorRun = "PZ0502"; // `pz retry` found no readable prior run to resume from
    // `pz retry` found a prior run that was interrupted before it recorded its outcome, so there is nothing to resume.
    // Re-run `pz run`.
    // Fix: Run `pz run` again; an interrupted run cannot be resumed.
    // Retryable: no
    public const string PriorRunIncomplete = "PZ0503"; // `pz retry`'s prior run snapshot is still "running" (crashed mid-run)
    // `pz retry` found a prior run that ended fatally (not with node failures), which cannot be resumed. Fix the cause and
    // re-run `pz run`.
    // Fix: Correct the cause of the fatal error, then run `pz run` again.
    // Retryable: no
    public const string PriorRunFatal = "PZ0504"; // `pz retry`'s prior run ended in an orchestrator-level "fatal"
    // A source dataset's incremental cursor column landed with a DuckDB type outside
    // int/bigint/decimal/date/timestamp -- discovered only at extraction time (no declared columns:
    // contract to catch it at compile time via PZ0212) -- or the stored watermark's cursor type does not
    // fit the column's declared or landed type (a hand-set `pz state set --type`, or a type change).
    // Fix: Declare the cursor in the dataset's `columns:` as int, bigint, decimal, date or timestamp, or fix the stored watermark with `pz state set` or `pz state clear`.
    // Retryable: no
    public const string UnsupportedCursorType = "PZ0505";
    // A node's owning source/sink instance CircuitBreaker is Open (or stayed Open through the executor
    // gate's bounded MaxOpenWaits give-up) -- the connector was never invoked for this attempt.
    // Fix: Wait for the connector's circuit breaker to cool down, then `pz retry`; if it keeps opening, fix what the earlier connector failures point at.
    // Retryable: yes
    public const string BreakerOpen = "PZ0506";
    // `pz cdc drop` requires exactly one <source>.<dataset> target argument -- missing, extra, or
    // malformed (not exactly one '.').
    // Fix: Pass exactly one `<source>.<dataset>` argument to `pz cdc drop`.
    // Retryable: no
    public const string CdcTargetInvalid = "PZ0507";
    // `pz cdc drop`'s target does not resolve to a source/dataset the project declares, or resolves to
    // one that is not a `sync: { mode: cdc }` dataset.
    // Fix: Name a declared dataset with `sync: { mode: cdc }`.
    // Retryable: no
    public const string CdcTargetNotFound = "PZ0508";
    // A check node failed: rows violate a not_null, unique, row_count, freshness, accepted_values or custom_sql check, or
    // the check type is unknown. The message gives the violation count and up to five sample rows; fix the data or the check.
    // Fix: Correct the data or the check, using the violation count and sample rows in the message.
    // Retryable: no
    public const string CheckFailed = "PZ0510";
    // `pz clean`: --keep-last and --older-than are the two ways to pick which runs are candidates, and
    // exactly one may be given. There is deliberately no "keep N and anything newer than D"
    // combination -- one selector, one mental model.
    // Fix: Pass either `--keep-last` or `--older-than` to `pz clean`, not both.
    // Retryable: no
    public const string CleanSelectorConflict = "PZ0511";
    // `pz clean`: a selector argument is unusable -- --older-than unparseable or non-positive, or
    // --keep-last negative. One code covers both because the user's next step is identical (fix the
    // argument), which is the test the error philosophy applies.
    // Fix: Pass `--older-than` a positive duration, or `--keep-last` a number of 0 or more.
    // Retryable: no
    public const string CleanSelectorInvalid = "PZ0512";

    // `pz state`: the key names no stored watermark, so there is nothing to show or change -- and the
    // next run already extracts that dataset in full. Names `pz state show` as the way to list what
    // exists, and `pz cdc drop` when the key has sync state instead.
    // Fix: Run `pz state show` to list the stored keys; use `pz cdc drop` for a key that holds sync state.
    // Retryable: no
    public const string StateKeyNotFound = "PZ0513";
    // `pz state rollback --to-run` names a run that recorded no usable watermark for this key --
    // artifacts purged, the run never touched the dataset, it tracked a different cursor column, or the
    // key resolved ambiguously against the recorded node names.
    // Fix: Pass `--to-run` a run that recorded a watermark for this key, or set the value with `pz state set`.
    // Retryable: no
    public const string StateRollbackTargetInvalid = "PZ0514";
    // The requested value cannot be used for this operation -- unparseable for the stored cursor type, a
    // rollback that would move the watermark FORWARD, or a stored type pz has no arithmetic for. Three
    // causes with three different next steps, deliberately collapsed into one code (a conscious
    // exception to PZ0512's stricter identical-next-step grouping); the message always names the next
    // step for the case that fired.
    // Fix: Follow the next step the message names: give a value the cursor type accepts, or roll back to an earlier value.
    // Retryable: no
    public const string StateValueInvalid = "PZ0515";
    // The invocation is unusable -- the subcommand's required flag (--to-run, --value) is missing, no
    // key was given, or stdout is not a TTY and --yes was not passed.
    // Fix: Give the key and the subcommand's required flag; pass `--yes` when not running in a terminal.
    // Retryable: no
    public const string StateArgumentInvalid = "PZ0516";
    // A run holds its RunDirLock, so its watermark advancement would silently overwrite this edit
    // (KeyedJsonStateStore.Set is a read-modify-write with no compare-and-swap). Names the live run id.
    // Fix: Wait for the named run to finish, then run the command again.
    // Retryable: yes
    public const string StateRunInFlight = "PZ0517";
    /// <summary>The configured state backend could not be reached, or authentication failed. Names the
    /// server and database, never the credential.</summary>
    // Fix: Check the state store's address and credentials and that it is reachable from this host; for a local store, look for a hung pz process.
    // Retryable: depends
    public const string StateStoreUnavailable = "PZ0518";

    /// <summary>The store's schema_version is NEWER than this build understands (a newer pz elsewhere
    /// may depend on columns this one does not know), or a forward migration failed partway.</summary>
    // Fix: Upgrade pz to the version that wrote the store's schema; if a migration failed, grant the state account DDL rights and run again.
    // Retryable: no
    public const string StateSchemaVersionMismatch = "PZ0519";

    /// <summary>A keyed-state write lost its optimistic-concurrency check — another run advanced the
    /// same dataset concurrently.</summary>
    // Fix: Run again; if concurrent runs over the same datasets are intended, split them by dataset.
    // Retryable: yes
    public const string StateConcurrencyConflict = "PZ0520";

    /// <summary>A <c>strategy: merge</c> output's staged input has NULL values in one or more declared
    /// merge <c>keys:</c>. A merge cannot match a NULL key (ON CONFLICT / MERGE ... ON never join on
    /// NULL), so such rows collapse within the batch (only one survives the key-dedup) AND re-insert on
    /// every run — silent data loss plus unbounded duplication, violating the merge = effectively-once
    /// delivery guarantee. Raised by SinkWriteExecutor as a NodeResult failure, before any session opens,
    /// mirroring the CDC-deletes <see cref="CdcDeleteKeysUnavailable"/> (PZ0340) guard.</summary>
    // Fix: Filter out or fill NULL merge keys in the pipeline that feeds the output.
    // Retryable: no
    public const string MergeKeyNull = "PZ0521";

    /// <summary>A <c>strategy: merge</c> output's staged input holds duplicate merge-key groups, which
    /// collapse to one connector-determined survivor (physical staging order, not cursor order — the
    /// sink ABI's documented Absorb contract). A WARNING code, never a failure: event-log-shaped inputs
    /// legitimately carry duplicate keys. When order matters, declare <c>duplicates: latest</c> with an
    /// <c>order_by</c> (or <c>duplicates: fail</c>, PZ0541), or dedup in the pipeline; an output with a
    /// declared policy never raises this. Carried by the <c>merge_key_duplicates_detected</c> run event's
    /// MCP-envelope warning projection.</summary>
    // Fix: Declare `duplicates: latest` with an `order_by`, or `duplicates: fail`, or dedup in the pipeline; ignore if any survivor will do.
    // Retryable: no
    public const string MergeKeyDuplicates = "PZ0522";

    /// <summary>A contract-less csv/json read's DuckDB-auto-detected DOUBLE column holds only whole
    /// numbers with at least one beyond 2^53 — the shape auto-detect produces from a &gt;int64 integer
    /// column, where digits may already have been silently lost. A WARNING code, never a failure:
    /// genuinely floating-point data can look integral. The remedy is a <c>columns:</c> contract
    /// (<c>bigint</c>/<c>ubigint</c>/<c>hugeint</c>), which loads such values losslessly and fails loudly
    /// on overflow. Carried by the <c>lossy_integer_inference_detected</c> run event's MCP-envelope
    /// warning projection.</summary>
    // Fix: Declare the column in a `columns:` contract as bigint, ubigint or hugeint.
    // Retryable: no
    public const string LossyIntegerInference = "PZ0523";

    /// <summary>A contract-less csv read's sniffed date/timestamp format is a day-first/month-first
    /// family and no value's day exceeds 12 — every value was ambiguous, so the field-order pick was a
    /// guess and a month-first source is misread on every row. A WARNING code, never a failure: the data
    /// may genuinely be day-first. Remedy: normalize the source to ISO 8601, or declare the column
    /// <c>varchar</c> and parse it explicitly in SQL. Carried by the
    /// <c>ambiguous_date_inference_detected</c> run event's MCP-envelope warning projection.</summary>
    // Fix: Normalize the source dates to ISO 8601, or declare the column `varchar` and parse it in SQL.
    // Retryable: no
    public const string AmbiguousDateInference = "PZ0524";

    /// <summary>One attempt of a node ran longer than <c>engine.node_timeout</c>; the engine cancelled
    /// it and the node stopped. The node fails without an in-run retry — a cancelled attempt can leave
    /// half-built staging that a second attempt in the same run would collide with — and
    /// <c>pz retry</c> reruns it in a fresh run. Next step: raise the limit if the node is
    /// legitimately that slow, otherwise look at what it was waiting on.</summary>
    // Fix: Run `pz retry` if the remote was just busy; raise `engine.node_timeout` if the node is legitimately slow.
    // Retryable: depends
    public const string NodeTimedOut = "PZ0525";

    /// <summary>A node was cancelled for exceeding <c>engine.node_timeout</c> and did not stop within
    /// the grace period: some call under it ignores cancellation. The abandoned work may still hold the
    /// run's DuckDB connection or a connector handle, so the rest of the run is cancelled rather than
    /// left to queue behind it.</summary>
    // Fix: Run `pz retry`; if it recurs, raise `engine.node_timeout` or report the connector whose call ignores cancellation.
    // Retryable: depends
    public const string NodeUnresponsive = "PZ0526";

    /// <summary>The run's sinks committed, but the watermark or sync state of one or more datasets could
    /// not be persisted afterwards. A notice, not a run failure: the data was delivered. The next run
    /// re-extracts those datasets from the previous value — harmless into merge/replace outputs,
    /// duplicate rows into append ones — so the notice names every dataset and why.</summary>
    // Fix: Check the state store, then `pz state show` for the named datasets; expect duplicate rows in append outputs on the next run.
    // Retryable: depends
    public const string StateNotAdvanced = "PZ0527";

    /// <summary>The exclusive, transaction-owned <c>sp_getapplock</c> that serializes concurrent
    /// <c>SqlStateSchema.EnsureCurrent</c> callers against the same schema could not be acquired within
    /// its timeout -- another process appears to be migrating (or is stuck holding the lock on) the same
    /// schema. Distinct from <see cref="StateSchemaVersionMismatch"/> (PZ0519): the connection and the
    /// schema shape are both fine here, so the actionable next step is "retry", not "check DDL
    /// rights".</summary>
    // Fix: Run again once the other process finishes migrating the state schema; if it stays stuck, find the session holding the lock.
    // Retryable: yes
    public const string StateSchemaMigrationLockTimedOut = "PZ0528";

    /// <summary>A keyed-state or run-artifact operation reached the store (the connection opened, or the
    /// HTTP transport got a response) but the operation itself failed -- a permanent SQL error, an
    /// exhausted transient-error retry budget, or an HTTP status the wire contract does not expect.
    /// Distinct from <see cref="StateStoreUnavailable"/> (PZ0518), which is "never got a response at
    /// all": a login failure, a permission error, and a syntax error all reach the store fine, so telling
    /// the operator to check connectivity would send them the wrong way. Names the SQL error number or
    /// HTTP status, never the connection string, a bearer token, or SQL text.</summary>
    // Fix: Act on the SQL error number or HTTP status the message names: fix permissions or the request, or run again if the store was overloaded.
    // Retryable: depends
    public const string StateQueryFailed = "PZ0529";

    /// <summary>A WARNING code, never a failure: <c>backend: http</c>'s <c>state.url</c> is plain
    /// <c>http://</c> and a bearer token (<c>PZ_STATE_TOKEN</c>) is configured -- the token travels in
    /// cleartext on the wire. Never blocks a run; an operator may have a deliberate reason (a
    /// loopback/VPN-only endpoint) this check cannot see.</summary>
    // Fix: Use an `https://` `state.url`, or ignore this warning if the endpoint is loopback or VPN-only.
    // Retryable: no
    public const string HttpStateTokenOverInsecureUrl = "PZ0530";

    /// <summary>An unhandled exception escaping `pz run`/`pz retry`/`pz test`/`pz connector test` execution
    /// was a <see cref="UnauthorizedAccessException"/> -- the OS refused a read or write under the project
    /// directory or <c>.pz</c>. Distinct from <see cref="UnexpectedEngineFailure"/> (PZ0500): the cause is
    /// named (permission, not "a pz defect"), so the next step is fixing filesystem permissions, not filing
    /// a bug. Raised by <see cref="Pz.Host.EngineFailureMapper"/>.</summary>
    // Fix: Correct the file permissions on the path the message names under the project or .pz.
    // Retryable: no
    public const string EngineAccessDenied = "PZ0531";

    /// <summary>An unhandled exception escaping the same execution paths as <see cref="EngineAccessDenied"/>
    /// (PZ0531) was an <see cref="IOException"/> carrying the OS's disk-full HResult (POSIX ENOSPC, or
    /// Windows ERROR_DISK_FULL/ERROR_HANDLE_DISK_FULL) -- checked by HResult, never by message text, so an
    /// unrelated IOException stays the generic PZ0500 instead of a guessed diagnosis. Raised by
    /// <see cref="Pz.Host.EngineFailureMapper"/>.</summary>
    // Fix: Free disk space on the volume that holds the project and .pz, then run again.
    // Retryable: no
    public const string EngineDiskFull = "PZ0532";

    /// <summary>An unhandled exception escaping the same execution paths as <see cref="EngineAccessDenied"/>
    /// (PZ0531) was an <see cref="IOException"/> carrying Windows' ERROR_SHARING_VIOLATION HResult -- another
    /// process has the file open without sharing it. Raised by
    /// <see cref="Pz.Host.EngineFailureMapper"/>.</summary>
    // Fix: Close the other process that has the file open, then run again.
    // Retryable: yes
    public const string EngineFileLocked = "PZ0533";

    /// <summary><c>pz runs --limit</c> was not a positive integer -- 0 or negative selects nothing
    /// useful, so unlike <c>pz clean --keep-last</c> (where 0 is a legitimate "every run"), there is no
    /// reading of 0 worth accepting here.</summary>
    // Fix: Pass `--limit` a positive integer.
    // Retryable: no
    public const string RunsLimitInvalid = "PZ0534";

    /// <summary><c>pz completion</c> was given a shell name none of the generators recognize.</summary>
    // Fix: Pass one of the shells the message lists.
    // Retryable: no
    public const string CompletionShellInvalid = "PZ0535";

    /// <summary>A value bound for the SQL Server state backend exceeds the length its
    /// <c>sp_executesql</c> parameter is declared with (e.g. a state key past 512 characters, a
    /// watermark cursor/value past 256) -- SQL Server assigns an over-long input into that declared
    /// length silently, with no truncation warning, so this is checked client-side and refused before
    /// the value ever reaches a command. Never a silent truncation: the message names the field kind
    /// and the limit, never the value itself (it may be a credential or otherwise sensitive).</summary>
    // Fix: Shorten the value the message names (for example the connection or entity name a state key comes from), or use another state backend.
    // Retryable: no
    public const string SqlStateValueTooLong = "PZ0536";

    /// <summary><c>pz preview --run</c>/<c>--run-dir</c> found nothing to read: the run directory, its
    /// <c>staging.duckdb</c>, the preview index (a run written by an older pz) or the node's relation (the
    /// node did not run, failed, or was outside the run's selection) is missing, the run is still in
    /// progress, or the kept relation no longer evaluates. Next step: preview it fresh with
    /// <c>pz preview &lt;node&gt; --fresh</c>, or pick a run that produced it.</summary>
    // Fix: Preview the node fresh with `pz preview <node> --fresh`, pick a run that produced it, or wait for the run in progress to finish.
    // Retryable: depends
    public const string PreviewUnavailable = "PZ0537";

    /// <summary><c>pz preview</c> was asked for a node that has no rows of its own to show: a sink or a
    /// check, or (from a run) an ephemeral pipeline, which is inlined into its readers and never stored.
    /// Next step: preview the pipeline that feeds the sink or check, or preview an ephemeral pipeline with
    /// <c>--fresh</c>.</summary>
    // Fix: Preview the pipeline that feeds the sink or check, or preview an ephemeral pipeline with `--fresh`.
    // Retryable: no
    public const string PreviewNodeNotPreviewable = "PZ0538";

    /// <summary><c>pz preview</c>'s options break a rule: not exactly one of <c>--run</c>,
    /// <c>--run-dir</c>, <c>--fresh</c>; <c>--limit</c> outside 1-500; <c>--slice</c> outside 1-100000 or
    /// without <c>--fresh</c>; <c>--vars</c> without <c>--fresh</c>; or a <c>--run</c> id that is not a
    /// plain run directory name. Next step: fix the option the message names.</summary>
    // Fix: Correct the `pz preview` option the message names.
    // Retryable: no
    public const string PreviewOptionsInvalid = "PZ0539";

    /// <summary>A rule of the dataset's own config skipped part or all of a read that would commit a watermark or a
    /// sync token (an incremental dataset, a feed or a CDC read; an http <c>on_status</c> rule with <c>action:
    /// skip</c>). The rows it did not read may exist, so the node fails and nothing the read produced is committed:
    /// neither the watermark nor the sync token moves and no sink receives it. Next step: narrow
    /// the rule (its <c>status</c> and <c>body_contains</c>), or use <c>action: permanent</c> or
    /// <c>transient</c>.</summary>
    // Fix: Narrow the rule's `status` and `body_contains`, or use `action: permanent` or `transient`.
    // Retryable: depends
    public const string SkippedReadOnIncremental = "PZ0540";

    /// <summary>A <c>strategy: merge</c> output with <c>duplicates: fail</c> found duplicate merge-key
    /// groups in its staged input. Without the policy they would collapse to an arbitrary survivor (the
    /// PZ0522 warning). The node fails before anything is written; the message carries counts only,
    /// never row values. Next step: dedup in the pipeline, or declare <c>duplicates: latest</c> with an
    /// <c>order_by</c>.</summary>
    // Fix: Dedup in the pipeline, or declare `duplicates: latest` with an `order_by`.
    // Retryable: no
    public const string MergeKeyDuplicatesRefused = "PZ0541";

    /// <summary>A <c>strategy: merge</c> output with <c>duplicates: latest</c> could not pick its survivor:
    /// either an <c>order_by</c> column is not in the staged input, or, within one key, two or more rows
    /// that differ share the highest <c>order_by</c> values (NULLs sort lowest), so "latest" names no
    /// single row. The node fails before anything is written. Next step: add a column to
    /// <c>order_by</c> that breaks the tie (a sequence number or a load timestamp).</summary>
    // Fix: Add a column to `order_by` that breaks the tie, such as a sequence number or load timestamp, and make sure every `order_by` column is in the staged input.
    // Retryable: no
    public const string MergeLatestAmbiguous = "PZ0542";

    /// <summary><c>pz staging query</c> found nothing to query: the run directory or its
    /// <c>staging.duckdb</c> is missing (cleaned), or the run is still in progress. The message names
    /// which.</summary>
    // Fix: Pick a run that still has its staging, or wait for the run in progress to finish.
    // Retryable: depends
    public const string StagingQueryUnavailable = "PZ0543";

    /// <summary><c>pz staging query</c>'s options break a rule: not exactly one of <c>--run</c> and
    /// <c>--run-dir</c>, a <c>--run</c> id that is not a plain run directory name, an empty
    /// <c>--sql</c>, or a <c>--limit</c> outside 1-500.</summary>
    // Fix: Correct the `pz staging query` option the message names.
    // Retryable: no
    public const string StagingQueryOptionsInvalid = "PZ0544";

    /// <summary><c>pz staging query</c>'s SQL did not run: it is not a single SELECT (or WITH … SELECT), it
    /// names a table or column the run did not stage, or DuckDB refused it (a write, a file or network
    /// access, which the read-only session forbids). The message carries DuckDB's own first line.</summary>
    // Fix: Write a single read-only SELECT over tables the run staged.
    // Retryable: no
    public const string StagingQueryFailed = "PZ0545";

    /// <summary>An output's staged input has columns the connector's Arrow path does not carry (STRUCT, LIST,
    /// MAP, VARIANT, ENUM, SMALLINT, TINYINT, unsigned integers, FLOAT, BLOB, TIME, INTERVAL, nanosecond or
    /// second timestamps). Raised before the connector opens a write session, so nothing is written. The
    /// message names each column with its DuckDB type and the cast that fixes it; a sink with a native copy
    /// (files, DuckDB-family) is unaffected.</summary>
    // Fix: Cast each column the message names in the pipeline SQL, using the cast it suggests.
    // Retryable: no
    public const string SinkColumnTypeUnsupported = "PZ0546";

    /// <summary>A <c>variant:</c> column could not become VARIANT after the land: it was not landed, it is not
    /// JSON text (VARCHAR or JSON), or some rows hold text that is not JSON. The message counts those rows;
    /// it never quotes a value.</summary>
    // Fix: Land the `variant:` column as JSON text, or clean the rows that hold text that is not JSON.
    // Retryable: no
    public const string VariantConversionFailed = "PZ0547";

    /// <summary>`pz cdc drop` refused: the replication slot exists and the state store cannot show it is its own
    /// (it holds no sync-state token for the dataset, or its token was read from another slot or passed by another
    /// reader), so it may be another environment's or state store's, and dropping it would lose that reader's
    /// changes. `--force` drops it anyway.</summary>
    // Fix: Make sure the slot is not another environment's, then run `pz cdc drop --force`.
    // Retryable: no
    public const string CdcDropWithoutPosition = "PZ0548";

    /// <summary>`pz test` refused a SQL Server state store whose schema is not at the version this pz needs
    /// (older, or not created yet): a test changes nothing outside its own run, so it never migrates or creates
    /// the schema. `pz run` once with this pz does.</summary>
    // Fix: Run `pz run` once with this pz to bring the state schema up to date, then `pz test` again.
    // Retryable: no
    public const string StateSchemaNotCurrent = "PZ0549";

    /// <summary>A sandbox run was asked for something it cannot do: a slice outside 1..100000, a retry (a sandbox is
    /// never retried), a comparison without data access, or a project whose engine settings the sandbox sink cannot
    /// honour. Next step: fix the request; `pz run --sandbox --slice N` takes N from 1 to 100000.</summary>
    // Fix: Correct the sandbox request: `pz run --sandbox --slice N` takes N from 1 to 100000, and a sandbox run cannot be retried.
    // Retryable: no
    public const string SandboxRequestInvalid = "PZ0550";

    /// <summary>A sandbox run reached a sink write that was not redirected to the sandbox database: the sink
    /// connection is not the sandbox's, or its file lies outside `.pz/sandbox/`. The node fails before the connector
    /// is opened, so nothing real was written. This is a pz defect, not a project error. Next step: report it, with
    /// the run id.</summary>
    // Fix: Report it as a pz bug, with the run id.
    // Retryable: no
    public const string SandboxEscape = "PZ0551";
    // `pz retry --run <id>` named a run that is not the newest, and a newer run has already run again some of the
    // nodes that run failed or skipped. Retrying it would repeat that work (an append output would get the rows twice)
    // and could write older data over newer.
    // Fix: Retry the newest run (`pz retry` with no --run), or run the flow again with `pz run`.
    // Retryable: no
    public const string RetryRunSuperseded = "PZ0552";

    /// <summary>An authoring tool's connection-config value looks like a literal credential (a
    /// password/token/key typed directly into YAML) rather than an env var reference (`${VAR}`) --
    /// refused rather than written, so a generated connections.yml never carries a secret in
    /// plaintext.</summary>
    // Fix: Reference the secret as `${VAR}` instead of typing the value into the config.
    // Retryable: no
    public const string McpLiteralCredential = "PZ0601";

    /// <summary>A YamlSurgeon mutation's target is inconsistent with the requested operation --
    /// InsertMappingEntry's key already exists, or ReplaceMappingEntry's/RemoveMappingEntry's key does
    /// not.</summary>
    // Fix: Read the file again and use the edit that matches it: insert a key that is absent, replace or remove one that exists.
    // Retryable: no
    public const string McpMutationTarget = "PZ0602";

    /// <summary>An MCP <c>pz_init</c>-style scaffolding tool's target directory exists and is not empty
    /// -- mirrors the CLI's <see cref="InitTargetNotEmpty"/> (PZ0130) for the MCP surface.</summary>
    // Fix: Target a new or empty directory.
    // Retryable: no
    public const string McpInitDirNotEmpty = "PZ0603";

    /// <summary>An MCP tool that would run the project (or otherwise needs the run lock) found another
    /// run already holding it -- refused rather than contending, since an agent-driven run has no
    /// interactive operator to arbitrate a conflict.</summary>
    // Fix: Wait for the other run to finish, then call the tool again.
    // Retryable: yes
    public const string McpRunLockHeld = "PZ0604";

    /// <summary><c>pz mcp init</c>'s client-setup surface is invalid -- either an existing client config
    /// file (`.vscode/mcp.json`, `.mcp.json`, `~/.copilot/mcp-config.json`, `opencode.json`) fails to
    /// parse as JSON, so pz refuses to overwrite it and leaves it byte-untouched, or the invocation
    /// itself named no client and no `--all`, or named a client outside
    /// `vscode`/`claude-code`/`copilot-cli`/`opencode` -- explicit over implicit, the same posture as
    /// <see cref="MultiFlowNeedsSelection"/> (PZ0215).</summary>
    // Fix: Correct the client config file's JSON, or name a client (vscode, claude-code, copilot-cli, opencode) or `--all`.
    // Retryable: no
    public const string McpClientConfigInvalid = "PZ0605";

    /// <summary>Under `pz mcp`, a localfiles <c>path:</c>/<c>root:</c>/<c>base_dir:</c> resolving outside
    /// the project directory — refused uniformly (verify, execute, introspect, and proposed authoring
    /// blocks), matching the posture PZ0602 takes for <c>../</c> in mutation targets. The plain CLI stays
    /// paths-are-trusted; only the agent surface refuses.</summary>
    // Fix: Use a path inside the project directory.
    // Retryable: no
    public const string McpPathEscapesProject = "PZ0606";

    /// <summary>Under `pz mcp`, the documentation tools could not reach the documentation site. The
    /// docs are published rather than shipped inside the tool, so these three tools — and only these
    /// three — need network access; every other tool keeps working offline. Reported as a real error
    /// naming the URL, never as an empty result, so a wrong or unreachable <c>PZ_DOCS_URL</c> mirror
    /// is diagnosable instead of looking like documentation that simply has no match.</summary>
    // Fix: Check the network, or set PZ_DOCS_URL to a reachable documentation mirror.
    // Retryable: depends
    public const string McpDocsUnavailable = "PZ0607";

    /// <summary>Under `pz mcp`, a documentation request the catalog cannot answer as asked: a slug no
    /// published page carries, or an empty search query. Deliberately distinct from PZ0607 — "the site
    /// is unreachable" and "you asked for a page that does not exist" need different fixes, and
    /// collapsing them would send a caller checking its network over a typo.</summary>
    // Fix: Use a slug the catalog lists, or give a non-empty search query.
    // Retryable: no
    public const string McpDocsRequestInvalid = "PZ0608";

    /// <summary>Under `pz mcp`, a tool handler failed with an exception no handler-level catch
    /// classified. Never a diagnosis — it is the backstop that keeps the "no silent failures" rule
    /// true across the MCP boundary: without it the SDK answers its own "An error occurred invoking
    /// '&lt;tool&gt;'." with the exception text discarded, leaving an agent nothing to act on and no
    /// server-side trace either. A PZ0609 in the wild means a real handler is missing a typed catch;
    /// the exception text it carries is what identifies which.</summary>
    // Fix: Read the exception text it carries and report it as a pz bug; call the tool again if the failure was a one-off.
    // Retryable: depends
    public const string McpToolFailed = "PZ0609";

    /// <summary>Under `pz mcp`, a documentation response (the http/file `llms.txt`/`llms-full.txt`
    /// fetch, or an individual page) exceeded the size pz's docs tools refuse to consume. Deliberately
    /// distinct from PZ0607 -- the source WAS reached; "could not reach" would misdiagnose an
    /// unbounded/misconfigured mirror as a connectivity problem. Never a silent truncation: a caller
    /// gets a real error naming the cap, not a corrupt partial document.</summary>
    // Fix: Point PZ_DOCS_URL at the official documentation site or a mirror that serves normal-sized pages.
    // Retryable: no
    public const string McpDocsResponseTooLarge = "PZ0610";

    /// <summary>Under `pz mcp init`, an existing client config file (`.vscode/mcp.json` and similar)
    /// parses only tolerantly -- it legally carries comments/trailing commas (JSONC). Distinct from
    /// <see cref="PzErrorCode.McpClientConfigInvalid"/> (PZ0605, broken JSON): the file is recognized, not broken, but merging the pz entry in and
    /// serializing back through <c>System.Text.Json</c> would silently delete every comment, so pz
    /// refuses to rewrite it and instead hands back the exact entry to paste in by hand.</summary>
    // Fix: Paste the entry pz returns into the client config file by hand.
    // Retryable: no
    public const string McpClientConfigHasComments = "PZ0611";

    /// <summary>Under `pz mcp --allow-data`, <c>pz_staging_query</c> refused a run in which some node has a
    /// <c>redact: true</c> column, or whose preview index is missing (a run written by an older pz, so redaction
    /// cannot be ruled out), or one in which some node has a <c>pii: true</c> column (a query cannot mask it from an AI actor). A query can join, rename and compute columns, so a node's mark cannot be attached to
    /// anything it returns, and an operator who marked a column expects the agent never to see it. The message
    /// names the nodes. Next step: use pz_preview for those nodes, which masks them, or drop
    /// <c>redact: true</c> if the column is not sensitive.</summary>
    // Fix: Use pz_preview for the nodes the message names, which masks them, or drop `redact: true` if the column is not sensitive.
    // Retryable: no
    public const string McpStagingQueryRedacted = "PZ0612";

    /// <summary><c>pz explain</c> / <c>pz_explain</c> was given something that is not a known error code. The
    /// message echoes the input; the hint names the nearest code when one is a single edit away. Next step:
    /// run `pz explain --all` for the list.</summary>
    // Fix: Run `pz explain --all` for the list of codes.
    // Retryable: no
    public const string ExplainCodeUnknown = "PZ0613";

    /// <summary>A fix could not be applied: <c>pz_apply_fix</c> found no diagnostic matching what the caller named (or
    /// several), the fix index is out of range, an edit lies outside the project directory, or the files no longer
    /// hold what the diagnostic saw (an edit's range is outside the text, two edits overlap, a file to create exists, a
    /// file changed while the fix was being applied). Nothing is written: a fix applies whole or not at all. Next step:
    /// run pz_validate again and apply the fix of the diagnostic it reports now.</summary>
    // Fix: Run pz_validate again and apply the fix of the diagnostic it reports now.
    // Retryable: no
    public const string FixNotApplicable = "PZ0614";

    /// <summary><c>pz fmt</c> refused to write: the formatted project would not compile to the same manifest (a changed node id
    /// or option), formatting once did not reach a fixed point, or a path it was asked to format is not a file or directory
    /// inside the project. Nothing is written: a format applies whole or not at all. Next step: run `pz fmt --check --explain`
    /// to see which edit is involved, and report it; the project as it stands is unchanged and still valid.</summary>
    // Fix: Run `pz fmt --check --explain` to see the edit involved and report it; the project is unchanged.
    // Retryable: no
    public const string FmtUnsafe = "PZ0615";

    /// <summary><c>pz lineage</c> / <c>pz_lineage</c> was given a node that is not in the project. The message
    /// echoes the name and the hint names the nearest node when one is a single edit away. Next step: run `pz ls`
    /// for the node names, or name a source or sink as <c>connection.entity</c>.</summary>
    // Fix: Use a node name from `pz ls`, or name a source or sink as `connection.entity`.
    // Retryable: no
    public const string LineageNodeUnknown = "PZ0630";

    /// <summary><c>pz lineage</c> / <c>pz_lineage</c> named a column the node does not produce. The message lists
    /// the node's columns and the hint names the nearest one. A node whose output schema could not be bound (an
    /// upstream source with no <c>columns:</c> contract and no run to observe) has no column list to check against.
    /// Next step: pick one of the listed columns, or declare the source's columns.</summary>
    // Fix: Pick one of the columns the message lists, or declare the source's `columns:`.
    // Retryable: no
    public const string LineageColumnUnknown = "PZ0631";

    /// <summary><c>pz lineage</c> / <c>pz_lineage</c> was given arguments that cannot be combined or read: both
    /// <c>--upstream</c> and <c>--downstream</c>, an unknown <c>direction</c>, or a negative <c>depth</c>. Next
    /// step: pass one direction and a depth of 1 or more.</summary>
    // Fix: Pass one direction and a depth of 1 or more.
    // Retryable: no
    public const string LineageArgumentInvalid = "PZ0632";

    /// <summary><c>policy.yml</c> is malformed: not YAML, an unknown key at any level, <c>version</c> missing or not 1,
    /// an environment or actor block that is not a mapping, a <c>run</c> other than none/sandbox/real, a connection
    /// glob list that is not a list of strings, an <c>approval</c> entry that names no known strategy, or a budget
    /// that is not a non-negative integer (sizes may end in KiB, MiB or GiB). Every problem in the file is reported
    /// at once. Next step: fix the named key; a policy file that cannot be read stops every command rather than
    /// silently allowing everything.</summary>
    // Fix: Correct the policy.yml key the message names.
    // Retryable: no
    public const string PolicyInvalid = "PZ0620";

    /// <summary>The project's policy for this environment and actor does not allow this kind of run: <c>run: none</c>
    /// forbids any run, retry, sandbox or state change, and <c>run: sandbox</c> allows only <c>--sandbox</c>. The
    /// policy narrows what flags and credentials allow and never widens it, and locally the actor is advisory (anyone
    /// holding the shell can change it), so this guards a cooperating agent, not a hostile one. Next step: run with
    /// <c>--sandbox</c>, or ask whoever owns policy.yml to change the rule for this environment.</summary>
    // Fix: Run with `--sandbox`, or ask whoever owns policy.yml to change the rule for this environment.
    // Retryable: no
    public const string PolicyRunScopeDenied = "PZ0621";

    /// <summary>A node reads or writes through a connection the policy does not permit for this environment and actor
    /// (<c>connections.read</c> / <c>connections.write</c> globs, where only <c>*</c> is a wildcard and matching is
    /// case-sensitive), or <c>--env</c> names an environment policy.yml does not list while <c>strict_env: true</c>.
    /// The message names the connection and the rule. Next step: use a permitted connection, add the connection to
    /// the rule, or fix the environment name.</summary>
    // Fix: Use a permitted connection, add the connection to the policy rule, or fix the `--env` name.
    // Retryable: no
    public const string PolicyConnectionDenied = "PZ0622";

    /// <summary>The run would do something policy.yml lists under <c>approval</c> (a replace, merge or append write,
    /// a full refresh, a state rollback or clear, a cdc drop), and no approved plan was given. An approval is a hash
    /// of the exact effects, so it binds a person's review to what will happen. The message names each strategy and
    /// the effects hash to approve. Next step: review <c>pz plan --json</c>, then run again with
    /// <c>--approved-plan &lt;effectsHash&gt;</c> (MCP: <c>approved_plan</c>). A sandbox run never needs approval.</summary>
    // Fix: Review `pz plan --json`, then run again with `--approved-plan <effectsHash>` (MCP: `approved_plan`).
    // Retryable: no
    public const string PolicyApprovalRequired = "PZ0623";

    /// <summary>A run wrote more than the policy's <c>budgets.max_rows_written</c> or <c>max_bytes_written</c>, summed
    /// over every sink of the run. A sink whose write is transactional is aborted before the batch that crosses the
    /// cap, so nothing past the cap commits; a sink that writes natively or spools is checked after its write and its
    /// node fails with this code, so such a sink may already have written. Budgets are enforced while the run
    /// executes, never estimated beforehand. Next step: narrow the selection, raise the budget, or run in a sandbox.</summary>
    // Fix: Narrow the selection, raise the budget in policy.yml, or run with `--sandbox`.
    // Retryable: no
    public const string PolicyBudgetExceeded = "PZ0624";

    /// <summary>The approved plan hash does not match the effects this run would have, so the run was refused before
    /// any source was read or any target touched. The message lists the effects added, removed and changed, by kind
    /// and node id; it never carries SQL or connection text. An approval covers effects, not data: the same hash may
    /// write different rows. Next step: run <c>pz plan --json</c> again, review what changed, and approve the new
    /// hash.</summary>
    // Fix: Run `pz plan --json` again, review what changed, and approve the new hash.
    // Retryable: no
    public const string PolicyApprovedPlanMismatch = "PZ0625";

    /// <summary>A staging query or preview touched a column the policy hides from this actor
    /// (<c>hide_columns</c>, entity-or-output <c>.</c> column globs). A query can rename, join and compute, so a
    /// hidden column cannot be tracked through one: the query is refused, not masked. Next step: preview the node
    /// (hidden columns are masked there) or ask for the column to be removed from <c>hide_columns</c>.</summary>
    // Fix: Preview the node instead (hidden columns are masked there), or ask for the column to be removed from `hide_columns`.
    // Retryable: no
    public const string PolicyColumnHidden = "PZ0626";

    /// <summary>An agent (the MCP server, or <c>--actor agent</c>) supplied an approved plan hash, but no unexpired,
    /// unrevoked approval for that hash was recorded by a person with <c>pz approve</c>. The agent can compute a hash
    /// itself from the plan, so a bare hash proves nothing; the run was refused before any source was read. Next step:
    /// a person reviews the plan and runs <c>pz approve &lt;hash&gt;</c> in a shell. Locally this stops an agent that has
    /// no shell from approving its own plan; it is advisory against anyone who does.</summary>
    // Fix: Have a person review the plan and run `pz approve <hash>` in a shell.
    // Retryable: no
    public const string PolicyApprovalNotRecorded = "PZ0627";

    /// <summary>Approval commands (<c>pz approve</c>, <c>--list</c>, <c>--revoke</c>) are for a person: they were run as
    /// the agent actor (<c>--actor agent</c> or <c>PZ_ACTOR=agent</c>), or the hash or duration given was not valid.
    /// Next step: run the command as a human, in a shell the agent does not control.</summary>
    // Fix: Run the approval command as a person, in a shell the agent does not control, with a valid hash and duration.
    // Retryable: no
    public const string PolicyApproveRefused = "PZ0628";

    /// <summary>A source or sink location (<c>root</c>, <c>path</c>, <c>base_dir</c>, <c>data_path</c> or the entity name
    /// under a root, of localfiles, sqlite, duckdb, ducklake or iceberg) resolves to the project's own <c>.pz</c>
    /// directory or inside it, where run state, sandboxes and recorded approvals live. Refused for every actor at
    /// compile, before anything is read or written; <c>..</c> is folded first, so <c>data/../.pz</c> is caught. The
    /// sandbox's own redirected sink under <c>.pz/sandbox/</c> is made after compilation and is not affected. Next
    /// step: use another directory (a sibling such as <c>.pzdata/</c> is fine).</summary>
    // Fix: Point the location at a directory outside .pz, for example a sibling such as `.pzdata/`.
    // Retryable: no
    public const string LocationInsideProjectState = "PZ0629";

    /// <summary><c>pz serve --http</c> was asked to listen on an address that is not loopback (or on a name that is not
    /// known to be) with no bearer token configured. A server reachable from other machines that accepts any caller
    /// would hand an unauthenticated stranger the project's tools, so it refuses to start. Next step: set
    /// <c>PZ_SERVE_TOKEN</c> (or pass <c>--token-file</c>), or listen on 127.0.0.1.</summary>
    // Fix: Set PZ_SERVE_TOKEN (or pass `--token-file`), or listen on 127.0.0.1.
    // Retryable: no
    public const string ServeListenRefused = "PZ0616";

    /// <summary>A request to <c>pz serve --http</c> was refused before reaching any tool: the bearer token is missing
    /// or wrong, the <c>Origin</c> is not allowed (a browser page on another site), or the <c>Host</c> header is not a
    /// loopback name on a loopback listener (DNS rebinding). The response body names which. Next step: send
    /// <c>Authorization: Bearer &lt;token&gt;</c>, or have the operator list the origin with <c>--allow-origin</c>.</summary>
    // Fix: Send `Authorization: Bearer <token>`, or have the operator allow the origin with `--allow-origin`.
    // Retryable: no
    public const string ServeRequestRefused = "PZ0617";

    /// <summary>The command line itself is wrong: an option the verb does not have, a command pz does not know, a
    /// missing or extra argument, or an option value outside what it accepts. Every verb reports it the same way and
    /// exits 2. Next step: run `pz &lt;verb&gt; --help` for the verb's arguments and options, or `pz --help` for the
    /// list of verbs.</summary>
    // Fix: Run `pz <verb> --help` for the verb's arguments and options, or `pz --help` for the list of verbs.
    // Retryable: no
    public const string UsageInvalid = "PZ0618";

    /// <summary>An editor overlay (unsaved buffers laid over the project on disk, `--overlay` or a host's
    /// <c>Overlay</c> option) was refused before anything was read: a path that is absolute, leaves the project, names
    /// a hidden directory such as <c>.pz</c> or <c>.git</c>, is not a project file (<c>.yml</c>, <c>.yaml</c>,
    /// <c>.sql</c>, <c>.md</c>), repeats another entry, or is too large; malformed overlay JSON; or an overlay given to
    /// a verb that writes (run, retry, test), which only ever runs the files on disk. Next step: send project-relative
    /// paths of project files, or save the files and run without the overlay.</summary>
    // Fix: Send only project-relative paths of .yml, .yaml, .sql or .md files inside the project, or save the files and run without --overlay.
    // Retryable: no
    public const string OverlayRefused = "PZ0619";
}
