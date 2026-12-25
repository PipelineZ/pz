# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions are git
tags (`v*`), computed into package versions by MinVer. Breaking changes are listed
first in each release, each with a migration note — see
the [versioning policy](https://pipelinez.dev/versioning/).

## [Unreleased]

### Fixed

- **`pz connector test` no longer fails a connector that stopped cleanly.** `clean-exit-on-shutdown` now and then
  reported `Shutdown RPC failed: Unavailable` when a connector answered and exited faster than pz read the answer. A
  connection lost during the call now passes if the process exits with code 0, and fails with the exit code otherwise.
- **A source column pz cannot load is named in the error.** A connector that returned an Arrow type outside pz's set
  failed with `PZ0501: Arrow type '***' has no DuckDB mapping in the v0 type matrix`: the type was masked and the column
  never named. The message now lists every such column with its type, the types that do load, and what to do.

## [0.31.1] - 2026-12-25

### Fixed

- **MCP `pz_connector_reference` works in a project that uses an external connector.** It failed with `PZ0609` for the
  whole project, builtin connectors included, because an external connector publishes its option schemas only once its
  process is running. The tool now starts each one, without any value from `connections.yml`, reads its schemas and
  stops it. A connector that cannot start carries an `error` (`code`, `message`) in place of its schemas, and the others
  are still returned.

### Changed

- Dependencies: Google.Protobuf 3.37.1, JsonSchema.Net 9.7.3 and, in the Rust connector SDK, tonic 0.14.11, arrow
  60.2.0 and rustls 0.23.49.

## [0.31.0] - 2026-12-23

### Breaking

- **A watermark whose cursor column is marked is not recorded as a value.** When the cursor column of an incremental
  source is marked `redact: true` or `pii: true` anywhere in the project, or hidden by any `hide_columns` rule,
  `run_results.json` writes `watermark: { cursor, type, value: null, withheld: "marked" }`, the SQL Server run store
  writes a NULL `watermark_value`, the change report leaves out `from`/`to`, `node_sql` shows a placeholder for the
  stored literal and an agent's `pz_state` gets `value: null, withheld: "marked"`. The stored watermark still
  advances and `pz retry` still reuses the load (the raw value stays in the run's own staging). `pz state rollback
  --to-run` to such a run is refused (`PZ0514`). Migration: a reader of `watermark.value` treats null as withheld;
  set a value with `pz state set` instead of rolling back to a withheld run.
- **An agent reads a check's failure as counts while the project masks anything.** MCP `pz_run`, `pz_retry`,
  `pz_run_results` and a sandbox change report built for an agent replace a check's message with the counts it
  measured while any column is marked or hidden, and a failing freshness check no longer prints its newest value in
  that case. Migration: read `observed` for the numbers.

### Added

- **Check nodes report what they measured.** Every check that runs writes `observed` (`metric`, `value`, `unit`,
  `rows`, `bound`, `passed`, and `latest` for freshness) to `run_results.json` and `node_completed`, on a pass as
  well as a fail; the analysis manifest describes each check's `metric`, `unit` and `bound` as `check`.
- **Sinks report how fresh their data is.** A sink with an event-time column writes `dataAsOf` (`column`, `source`,
  `max`, `rows`, `nulls`, `strategy`). The column is `event_time: true` on a column entry of the sink entity or the
  written pipeline, else the pipeline's freshness check column, else the one upstream incremental cursor; two declared
  columns are `PZ0150`. The analysis manifest lists it as `eventTime`.
- Pz.Contracts: `CheckObserved`, `DataAsOf`, `FactBound`, `DataFactsJson`, `ManifestCheck`, `ManifestEventTime`,
  `NodeWatermark.Withheld`, `ChangeWatermark.Withheld`, `WatermarkEntry.Withheld`.

### Security

- A data fact derived from a cell (a freshness check's age and newest value, a sink's newest event time) is withheld,
  never selected, when its column is marked or hidden; counts stay. A value a run secret would alter is withheld
  whole. `masked: true` on a fact tells a reader to apply the AI counts-only rule, and stays set when `pz retry`
  carries the fact forward under the current marks.

## [0.30.0] - 2026-12-23

### Breaking

- **A source load is shown by its canonical name.** `pz ls`, the console and the live tree name a source load
  `crm.customers` instead of `src_crm__customers`; the id, the internal name and every selector that took it are
  unchanged. Migration: a script that parsed `pz ls` for `src_*` names reads the id with `pz ls --json`, or matches
  the canonical name.
- **`hide_columns` matches more.** A rule hides a column if it matches any name of the relation (internal,
  canonical, each label), ignoring case, and also compared folded (every character outside `[A-Za-z0-9_*]` as `_`),
  so `orders.*` now also hides `orders_daily`. Migration: none needed for safety; narrow a rule that now hides a
  column you want shown.
- **Marks apply across the project.** A column marked `redact: true` or `pii: true` on any node (a source, an
  entity, an ephemeral pipeline) is masked by name in every preview, check sample and recorded profile, also where
  it passes through a pipeline that does not mark it again; before, a mark applied to its own node only. A run read
  inside a project is also masked by what is marked now, and is refused (`PZ0537`) while the project does not
  compile. `pz preview --actor agent` masks pii as `pz_preview` does. A `--run-dir` under a project's `.pz/runs`
  (symlinks resolved) takes its policy, marks and actor from that project (a different `--project` is refused); an
  agent is refused a run directory no project owns. Migration: none needed for safety; rename a column downstream,
  or drop the upstream mark, if it should be shown.

### Added

- **Canonical node names.** Every node carries a `label` next to its name: `raw.orders` for a source load,
  `lake.orders_curated` for a sink write, `orders_enriched:not_null(id,email)` for a check. Selectors, `pz run`,
  `pz preview` and `pz profile` accept either; `label` is in the manifest, `run_results.json`, `node_started` and
  `node_completed`.
- **Unsaved editor buffers (`--overlay`).** `pz validate`, `compile` and `ls` take `--overlay <file|->`, a
  JSON document `{"files":[{"path","content"}]}` laid over the project on disk (`content: null` deletes a file); the
  Pz.Host API takes it as `AnalyzeOptions.Overlay`, `OpenOptions.Overlay` and `CompileSqlOptions.Overlay`. An overlay
  changes what SQL is compiled and shown, never security posture: extensions, connectors, state and policy come from
  the saved files, buffers render `env()` and `${...}` as placeholders, may not loop or assign, and are dry-compiled
  with DuckDB external access off. No connector is opened with buffer settings: `validate` skips the connectors'
  own config checks under an overlay (with a notice). `run`, `retry`, `plan`, `preview`, `restore`, `connectors` and
  `validate --fix/--connect` refuse an overlay with `PZ0619`.
- **`pz compile <node>...`** prints the SQL a node will run without running it (`--json`:
  `{nodes:[{id,name,label,kind,file,sql,verbatim,note}],notices}`); `PzHost.CompileSql` does the same.
- **The language server analyses as you type** (300 ms after the last edit, over every open buffer) and goes to the
  definition of `ref()`, `source()` and `sink()`.
- **Blocking and warn checks.** A check takes `severity: error|warn` and `blocks: sink|none`; `engine.check_blocks:
  sink` makes every error check block by default. A failed blocking check skips every sink write downstream of what
  it checks (`status: skipped`, `blockedBy`); a warn check that finds violations succeeds with `warning`. Both are in
  `run_results.json` and `node_completed`. `severity: warn` with `blocks: sink` is `PZ0113`.
- **Typed vars.** `vars: { n: { type: integer, default: 10, description: ..., options: [...] } }` with types string,
  integer, number, boolean and date; defaults and `--vars` values are coerced and checked (`PZ0138`). The manifest
  lists `vars[]`; a var whose default reads the environment, or whose name looks like a credential, is `withheld`.
- **JSON Schemas for editors** at `https://pipelinez.dev/schemas/{project,connections,pipeline_config,policy}/v1.json`;
  every template starts with a `yaml-language-server` modeline.

### Security

- YamlDotNet 18.1.2 (GHSA-r5w3-c3gf-w53h: recursive node hashing could exhaust the stack). pz also refuses YAML
  nested more than 64 levels deep (aliases included) as malformed YAML (PZ0101) before mapping it.
- The CLI masks for the actor the policy resolves (`PZ_ACTOR=agent` or `--actor agent`), as the MCP tools do:
  `pz preview` and `pz profile` (which gains `--env` and `--actor`) withhold pii from an agent, and `pz staging
  query` refuses an agent before any SQL runs while any column is marked anywhere in the project (`PZ0612`).
  A run-mode preview masks every column the run marked on any node, not only the previewed node's own marks.
- An agent reads profile cell values (min, max, median, top values) only while nothing in the project is marked
  or hidden: otherwise `pz_profile` and `pz profile --actor agent` answer with counts only, since a renamed copy
  of a marked column carries no mark.
- A warn check's `warning`, profile cell values and retry reasons pass the run secret set, like error messages;
  profile values are masked whole before they are cut, and a column that held a run secret loses its mean.
- An MCP sandbox run's change report and `pz_profile` mask `pii: true` columns and policy-hidden columns, as every
  preview does.
- **A failing check's sample shows less while masking is in use.** When the project marks any column `redact: true`
  or `pii: true`, or policy.yml has any `hide_columns` rule (for either actor), a sample shows a value only for a
  column the check names directly that is top-level, of a scalar type and not withheld under any name; every other
  column is `•••`, put in place in DuckDB before the value reaches pz. A `custom_sql` check's sample is dropped, and a
  `freshness` check on a withheld column does not print its max.
- `connector_log` events and connector notices pass the run secret set.
- `pz profile` applies policy.yml `hide_columns`.
- `policy.yml` is always read as saved: no caller can pick up an unsaved buffer of it.
- A profile records the columns its node marked `redact` or `pii` when the run compiled (`marked` in
  `run_results.json`). `pz_profile` (MCP) withholds the union of those and of what is marked now (including pii
  declared at a `source()` call site), and answers with counts only when it cannot tell: a profile without
  `marked`, a node no longer in the project, or a project that does not compile at the moment. A sandbox change
  report whose input is not a pipeline withholds every column. A connector line is withheld whole when the run's
  secrets are unknown.
- Masking keys on column names across the whole project: a column marked `redact` or `pii` on any node (ephemeral
  pipelines, entities and reads included) is withheld in every check sample and recorded as `marked` (and
  `markedRedacted`) on every profile; a column marked `redact` anywhere keeps counts only in every recorded profile.
  A column any environment's `hide_columns` rule hides keeps counts only in a recorded profile.
- `pz profile` also withholds columns marked `redact` since the run, and shows counts only when the project does
  not compile or the node is no longer in it. A sandbox change report masks `pii` columns whoever started the run
  and applies every environment's hide rules: the report is read later by anyone.
- A typed var read from the environment is masked in its coerced form.
- `pz_preview` of a run is refused while the project does not compile, and `pz_staging_query` is refused, before
  any SQL runs, while any column is marked anywhere in the project.

## [0.29.0] - 2026-12-20

### Breaking

- **A wrong command line is `PZ0618` on every verb.** An unrecognized option, an unknown command, a missing or extra
  argument and an option without its value print `error PZ0618: <what>` with a hint naming the verb's `--help`, and
  exit 2 as before, without System.CommandLine's help dump; a flag that needs another flag (`--compare` without
  `--sandbox`) and an option value out of range are `PZ0618` too. `PZ0210` now means only "a selector matched no node": `pz run --bogus` was `PZ0210`, and
  `pz run --all --no-color` was `PZ0216`. Migration: a script that matched `PZ0210` for a mistyped option matches
  `PZ0618`.
- **`--env` and `--actor` exist only on the verbs that evaluate policy** (`run`, `plan`, `test`, `retry`, `preview`,
  `staging query`, `approve`, `state rollback`/`set`/`clear`, `cdc drop`, `mcp`, `serve`). They were global and
  ignored elsewhere; passing one to another verb (`pz docs --env prod`) is now `PZ0618`. Migration: drop the flag
  there, or set `PZ_ENV`/`PZ_ACTOR`, which every verb still reads where it applies.

### Added

- **A failed node says where it broke, in a structure.** `node_completed` carries `diagnostic` on a failure (the
  envelope diagnostic shape: `code`, `message`, `file`, `line`, `next_step`, `location`, `nodeId`, `fingerprint`,
  plus new `retryable` and `docsUrl`), and `run_completed` names the first failure (`failedNode`, `firstError`).
  `run_results.json` carries the same objects (`nodes[].error.diagnostic`, `failedNode`, `firstError`), and so does
  the SQL Server artifact store's node payload. A SQL error in a pipeline points at its `.sql` line and column when
  pz ran the SQL as written, and the terminal prints that code frame and the code's docs link under the failed node.
  `diagnostic.message` of a pipeline or check node masks only the run's secrets, failing closed (every value read
  from the environment, every connection setting, credentials in strings and URLs), so a conversion error names the
  value; a read or write node, and every node of a project with a `redact` or `pii` column, keeps every literal
  masked as well. `errorMessage` now also masks those secret values wherever they appear (a double-quoted path, a
  check's offending value); a message with none in it is unchanged.
  `errorMessage` is unchanged.
- **`pz explain <code>` says how to fix it and whether a retry helps.** Each catalog entry has a fix, a retryable
  verdict (`yes`, `no` or `depends`) and a docs page (`https://pipelinez.dev/errors/pz####/`); `pz explain` prints
  them and the MCP `pz_explain` result carries `fix`, `retryable` and `docsUrl`. The whole catalog is
  `docs/error-catalog.json`.
- **`pz retry --run <runId>` retries a run other than the newest** (MCP `pz_retry` `run_id`). It refuses with the new
  `PZ0552` when a newer run already re-ran any node it would run, and reads sources again instead of reusing the
  older run's staged data.
- **Errors and warnings read like a compiler's in a terminal.** Each prints `error PZ####: <message>`, then
  `--> file:line:col`, the line with a caret under the range, `= hint: ...` and the error's first fix
  (`= fix: rename `thread` to `threads` (pz validate --fix applies it)`). The location falls back to `file:line` or
  `file`, and the frame is left out when the file cannot be read; from a credential-named key on (`password: ...`,
  `PWD=...`, `SECRET '...'`, the classifier `pz mcp` uses) the line prints as `***`, and so does a URL's userinfo.
  `--show-fixes` lists every fix. Under `--log-format json`, where a program reads stderr line by line, every diagnostic stays one line: `error PZ####: <message> (<file>:<line>), hint: ...`.
- **`pz validate --fix`** applies every fix that needs no choice (the diagnostic offers one fix, and it is one edit),
  validates again until no such fix is left (at most five rounds, since fixing one tier can reveal the next; an edit is
  applied once), prints
  `fixed <file>:<line>:<col>: <title> (<code>)` per fix, then reports what remains. Edits of a round are written
  together, to every file or none.
- **`pz --help` groups the verbs** under Start, Author, Run, Inspect, State and CDC, Connectors, and Agents and
  editors, one line each; a bare `pz` prints the same page (exit 2). `pz <verb> --help` is unchanged.
- **A project with no pipelines says so**: every verb that compiles prints
  `note: no pipelines yet: create pipelines/<name>.sql`, where `pz run` used to end at "0 succeeded" in silence. The
  `minimal` template scaffolds `pipelines/README.md` with a commented example.

### Changed

- **Every template passes `pz fmt --check` as scaffolded.** `sample`, `incremental`, `http` and `sqlserver` declared
  options as `source()`/`sink()` keyword arguments, which `pz fmt` moves into `connections.yml`; they now declare
  them there, under the entity, and `TemplateCatalogTests` fails a template that `pz fmt` would change. The
  call-site spelling stays valid.
- **The hint separator is `, hint: `** in every diagnostic's one-line text (`PzError.ToString`,
  `DiagnosticText.Format`, the `message` of a `pz preview --json` error, connector-test and PCP errors), where it was
  an em dash; a warning line's hint gains the `hint:` label. A consumer that splits on the old separator splits on
  `, hint: `.

## [0.28.0] - 2026-12-19

### Added

- **The sandbox change report says what a change does to each output.** The report gains a `summary` (Pz.Contracts
  `ChangeReport.Summary`, schema `change_report`, appended after `compare`): a one-line `headline` and, per sink
  output, a plain `line` such as `order_totals: adds order_count (BIGINT), largest_order (DOUBLE); 2 rows (real 2)`
  with its structured parts (`columns_added`, `columns_removed`, `types_changed`, `rows`, `real_rows`, `baseline`).
  `pz run --sandbox` prints the headline and these lines first, then the existing sections; `pz_run` with
  `sandbox: true` carries them in `change_report.summary`. The summary is derived and is no input of the effects
  hash. A report without it still reads.
- **A real run records the columns each sink was written.** After a sink commits, the columns of the relation it was
  fed (name and DuckDB type) are kept per output in `.pz/state/sink_schemas.json` (the `sink-schemas` scope of the
  SQL Server and HTTP state backends), separate from the source drift baselines in `schemas.json`. A sandbox run only
  reads it, so its Schema section now diffs against the last real write (`baseline: last_run`) where it used to say
  `none` for every sink, because nothing recorded sink schemas. `StateStores` gains a trailing `SinkSchemas` member.
- **`--compare` also reads the real target's columns.** When the real target is readable the schema diff uses its
  own columns (`baseline: real_target`, a new value of `schema.sinks[].baseline` and `summary.outputs[].baseline`),
  preferred over the recorded last write.

### Fixed

- **`pz run --sandbox --log-format json` no longer prints the change report as a bare JSON object on stdout** after
  the events, which broke consumers that expect one run event per line (`docs/events.md`). The stream now ends with
  `change_report_written`, whose `path` names the report file. A consumer that read that line reads the file the
  event names instead.
- **`--compare` reads a default localfiles sink.** It looked for `<root>/<entity>.<ext>`, where a source of that name
  reads, while the sink writes `<root>/<entity>/`, so the compare was `unreadable` for every localfiles sink without
  a `path:`. It now reads where the sink commits: that file for a replace, every file of its format there for an
  append.

## [0.27.0] - 2026-12-18

### Breaking

- **No source or sink location may resolve inside the project's `.pz` directory (PZ0629).** For every actor, compilation refuses a localfiles, sqlite, duckdb, ducklake or iceberg `root`, `path`, `base_dir`, `data_path` or entity name that, with `..` folded, equals or is under `<project>/.pz`, where run state, sandboxes and recorded approvals live; a sibling such as `.pzdata/` is fine. The sandbox's redirected sink under `.pz/sandbox/` is made after compilation and is unaffected. Symlinks are not followed.
  Migration: a project that kept data under `.pz/` (for example `root: .pz/data`) fails compilation with PZ0629;
  move that location outside `.pz/` (a sibling such as `data/` or `.pzdata/`) and update `root`/`path`.

### Changed

- **`pz plan --json` / `pz_plan` and `.pz/target/plan.json` gain the effects a run would have and their hash.** Every
  plan now carries `effects` (sink writes, the watermark and sync state an incremental or cdc source would advance)
  and `effects_hash` (`effectsHash` in plan.json, appended after `memoryBudget`): `sha256:` over the canonical,
  machine-independent bytes of the items. A plan with no policy.yml and no `--approved-plan` runs exactly as before;
  only these additive fields differ. `PlanWriter.Write` takes an optional effects list, and a plan written without
  one is byte-identical to before.
- **`pz` gains the global options `--env` and `--actor`** (so `pz --help` and the shell completions list them), and
  `OpenOptions`, `PlanOptions` and `PlanReport` grow trailing optional members.

### Added

- **`pz metadata` and the `run_metadata` contract: a finished run's metadata.json, with no data in it.** Per node the
  output schema, the profile the run recorded, the column lineage, description and owner; the analysis diagnostics;
  for a sandbox run its change report. Built from the run's `run_results.json` and an analysis with schemas bound (no
  secret needed), written byte-stable by `RunMetadataJson` (Pz.Contracts, schema `run_metadata` v1) and produced by
  `PzHost.RunMetadataAsync`; `pz metadata [--run <id>] [--out file]` prints or writes it. It is what a tool keeps
  or uploads after a run's staged data is gone.
- **`pz serve`: the MCP tools as a long-lived server.** `pz serve --stdio` (the default when stdin is redirected) or
  `pz serve --http [--listen 127.0.0.1:7433]` (streamable HTTP at `/mcp`) serves exactly the tools of `pz mcp`
  under the same gates (`--allow-run`, `--allow-data`, `policy.yml`; `pz mcp` is unchanged). It keeps the opened
  project and its compiled DAG warm between calls, keyed by a content hash of the project's YAML, SQL and lock file
  that is re-checked on every call, so an edit is never answered from a stale DAG. A run reports MCP progress
  notifications when the client sent a progress token. HTTP listens on loopback by default; a non-loopback
  `--listen` is refused (PZ0616) unless `PZ_SERVE_TOKEN` (or `--token-file`) is set, after which every request must
  carry it as a bearer token (PZ0617 otherwise), and `Origin` and, on loopback, `Host` are checked against
  DNS-rebinding and cross-site calls (`--allow-origin` adds origins). There is no TLS in pz; use a reverse proxy.
  `scripts/verify-aot.sh` now drives `pz serve --http` on the native image.
- **Every MCP tool answers structured content and advertises an output schema.** Each `tools/call` result carries
  the envelope as `structuredContent` beside the unchanged text block (the same bytes, so `pz mcp` text content is
  identical), and `tools/list` gains an `outputSchema` per tool: the Pz.Contracts `envelope` schema with `result`
  narrowed where the result is a contract shape (`pz_lineage` embeds the `lineage` schema) or has stable keys
  (`pz_compile`, `pz_plan`, `pz_validate`). A test validates each tool's real structured content against its schema.
- **`ManifestNode.Materialization` in the analysed manifest.** A pipeline node carries its `materialization`
  (`table`, `view` or `ephemeral`) in `PzHost.AnalyzeAsync`'s `Manifest` and the manifest schema; written only when
  set, and never to `.pz/target/manifest.json`.
- **`policy.yml`, the plan gate and `--approved-plan` (PZ0620-PZ0626).** An optional `policy.yml` at the project root
  says what a run may do, per environment (`--env`, `PZ_ENV`, else `default`) and actor (`human`, or `agent` via
  `--actor`/`PZ_ACTOR`; the MCP server is always the agent): `run: none|sandbox|real`, `connections.read|write` globs
  (`*` only, case-sensitive) checked against the compiled DAG, `approval` strategies (`replace`, `merge`, `append`,
  `full_refresh`, `state_rollback`, `state_clear`, `cdc_drop`) that need an approved plan, `hide_columns`
  (`entity.column` globs masked in previews and sandbox samples, and refusing a staging query over a run that stages
  one), and `budgets` (`preview_rows`, `max_rows_written`, `max_bytes_written`, enforced while the run writes: a
  transactional sink is aborted before the batch that crosses the cap, a native or spooled write fails its node after
  it). Policy only narrows what flags and credentials allow; with no policy.yml nothing changes. Locally the actor is
  advisory: whoever holds the shell can change it, so this guards a cooperating agent, not a hostile one; enforcement
  belongs to whatever picks the actor and environment server-side. A malformed policy.yml is PZ0620 and stops every
  command; `strict_env: true` makes an unlisted environment PZ0622, otherwise it falls back to `default` with a
  notice. `pz run|retry --approved-plan <effectsHash>` (MCP `approved_plan`) recomputes the effects of the effective
  selection before any source is read and refuses with PZ0625 unless they hash to exactly that; a policy strategy that
  needs approval (PZ0623) is satisfied only by a matching hash. There is no `--yes` bypass and a sandbox run never
  needs approval. `pz state rollback|clear|set` and `pz cdc drop` gate the same way (`--approved-plan`, the hash is
  printed by `--dry-run`). `run_started` gains `approvedPlan`. `Pz.Contracts` gains `EffectsHasher` and the `effects`
  schema; `Pz.Host` gains `PolicyEvaluator`, `PolicyScopes`, `EffectCalculator`, `StatePolicy`, `PzHost.ResolvePolicy`,
  `PlanReport.Effects/EffectsHash/PolicyDecisions` and `RunRequest.ApprovedPlan`. The new MCP tool `pz_policy` (always
  registered, read-only) returns the agent's effective rules.
- **`pz approve <effects-hash>`: an agent's `approved_plan` is honoured only for a hash a person recorded (PZ0627, PZ0628).**
  An agent (the MCP server, or `--actor agent`) can compute a plan's hash itself, so a bare hash is not an approval. `pz approve
  <hash> [--note <text>] [--expires <30m|12h|7d>, default 24h]` writes a byte-stable `.pz/approvals/<hash>.json` (hash,
  `approvedBy` `human:<os user>`, note, `createdAt`, `expiresAt`) atomically; `--list` shows them and `--revoke <hash>` deletes
  one. It is refused (PZ0628) for the agent actor. For the agent actor a matching hash with no unexpired record is refused
  (PZ0627) before anything is read; a human's `--approved-plan` still needs no record. No MCP tool writes under `.pz`, and
  `PathGuard` (PZ0606) now also refuses an authored connector path that points into `.pz`. Locally this stops an MCP-only
  agent from approving its own plan; it is advisory against anyone with a shell, which can change the actor or write the
  record, so enforcement belongs to px, server-side.
## [0.26.0] - 2026-12-18

### Breaking

- **`HostResult<T>.Errors` is `IReadOnlyList<Diagnostic>` (`Pz.Contracts`), not `PzError`.** `Pz.Host` no longer
  exposes the core error type in its result shape; `DiagnosticText.Format` gives the console text `PzError.ToString` gave.
  Migration (`Pz.Host` consumers; the API is experimental, `PZHOST001`): read `Code`, `Message`, `File`, `Line` and the
  new `Location`/`Fixes` off `Diagnostic`; where the old console text is wanted, call `DiagnosticText.Format(d)`.

### Changed

- **`PzHost.Analyze` drops a URL's whole query string from manifest settings and options.** 0.25.0 removed only
  query parameters with known secret names (`sig`, `token`, …), so a signed URL using another name (`sas=`,
  `X-Goog-Signature=`) kept its credential. The manifest now keeps scheme, host and path.

### Added

- **Intent as first-class: `description`, `owner`, column notes and `pii`, and `pz docs`.** A pipeline sidecar, a
  connection, and an entity in `connections.yml` take `description` (plain text, at most 2000 characters) and `owner`;
  a sidecar's or an entity's `columns:` list takes `{ name, description, pii }` (an entry without a `type` is
  documentation, never a contract), and a contract column's long form takes `description` and `pii`. `project.yml`
  takes `docs: { title, intro }`. Intent is excluded from every node id, so editing it invalidates no retry reuse and
  no watermark; with none declared, `manifest.json`, `plan.json`, `run_results.json` and events are byte-identical.
  New codes: PZ0150 (malformed intent or `docs:`), PZ0151 (typed and untyped column entries mixed), PZ0404 (a
  documented column the output or contract lacks, with the nearest name and a rename fix), PZ0152 (coverage under
  `--min`). The analysed `Manifest` gains `description`/`owner` on nodes, connections and entities, `description`,
  `pii` and `inheritedPii` on columns, and `docs`; `LineageGraph.PiiClosure` marks columns that derive from a pii
  column. `pii: true` hides a column from AI actors only: `pz_preview` masks it and `pz_staging_query` refuses a run
  that has one (PZ0612), while a person's `pz preview` is unchanged; `redact: true` stays absolute.
  `PzHost.RenderDocs` / `DocsAsync` and `pz docs [--out dir] [--runs] [--check-coverage [--min N]]` write a markdown
  catalog (index, one page per node and connection, a mermaid lineage diagram) from the manifest, byte-stable and
  without timestamps; `--check-coverage` exits 2 under the threshold.
- **Data profiles: `profile:`, `pz profile` and `pz_profile`.** A node opts in with `profile: true` (or `basic`/`full`, or
  a mapping with `mode`, `columns` or `exclude`, `top_k`, `top_k_max_distinct`, `sample`) under an entity's `read:`
  block, as a `source()` keyword argument (never both, PZ0341), or in a pipeline sidecar; `project.yml`'s
  `profile: { default: basic|full, timeout: 30s, max_rows: 100000000 }` opts every node in. With no opt-in nothing
  changes: no extra scan, and `run_results.json`, the event stream and every golden stay byte-identical;
  `PZ_PROFILE=off` turns every profile off. After a SourceLoad lands or a table Pipeline materializes, one aggregate over
  its staged table records the row count and each column's null count (`basic`); `full` adds min, max, approximate
  distinct count, mean, median (DuckDB `SUMMARIZE`) and the most frequent values of columns with few distinct values.
  The result is the node's `profile` block in `run_results.json` (schema and `Pz.Contracts.NodeProfile`) and a
  `profile_computed` event (`docs/events.md`). A profile is bounded (30 s per node, 200 columns, 100M rows unless
  `sample:` is set) and never fails a node or a run: when it cannot be taken it is recorded as `skipped` with a reason.
  min, max, median and frequent values are cell values, so they are withheld for a column marked `redact: true`
  (`withheld: "redacted"`), and values are cut to 64 characters. `pz profile <run|latest> <node>[.column] [--history N]
  [--json]` prints the recorded profile and its change against earlier runs without opening DuckDB; `--recompute` computes
  a fresh full profile from the run's retained staging. The MCP tool `pz_profile` (under `--allow-data`) does the same
  and answers counts-only when the run has withheld columns. A profile config error is PZ0369, a missing profile PZ0370.
  Sandbox runs record profiles for nodes that opted in.
- **`pz fmt [paths] [--check] [--diff] [--json] [--explain] [--force]`.** Puts `connections.yml` and the pipeline
  sidecars into one house form without re-emitting YAML: it plans plain text edits over the original files, so comments,
  quoting, blank lines and line endings (CRLF, byte-order mark, no final newline) survive. Connection keys are ordered
  `connector, description, owner, root, path`, then the connector's own options alphabetically, then
  `allow_unsigned_extensions, max_concurrency, rate_limit, retry, entities`; an entity's keys `description, owner, path,
  columns, read, write`; a sidecar's `pipeline, description, owner, materialization, strategy, tags, columns, profile,
  checks` (keys outside a table keep their relative order after it). The order inside lists, column contracts and
  `read:`/`write:` blocks is never touched, and a mapping with an anchor, alias, merge key or flow style is left alone and
  reported. It also moves the options of a `source()`/`sink()` call into `entities: <e>: read:`/`write:` in
  `connections.yml` (static options live in YAML; kwargs stay for what is SQL-local) when that is a pure relocation:
  every option a constant, none credential-like, the entity reached by one call, the options after the positional
  arguments, a block-style place to put them. Before it writes, it compiles the result in a scratch copy and requires the
  same manifest (node ids and options) and a second pass with nothing left to do; a move that fails that is retried as
  key order only, and one that still fails is refused (PZ0615) with nothing written. `--check` writes nothing, prints the
  unified diff and exits 1 when a file would change; `--json` is the MCP envelope with the whole format as one fix
  (`result.fix.edits`, the shape of a diagnostic's fix) and `applied`; `--explain` lists what moved and what stayed and
  why. `PzHost.Fmt`/`ApplyFmt` and `CompiledDag.CallSites` are the library surface; there is no MCP tool.

- **Column-level lineage: `pz lineage`, `pz_lineage`, `PzHost.LineageAsync`.** Shows which upstream columns a node's
  or a column's values are computed from, and what depends on them. Each output column is `direct` (a bare reference),
  `derived` (an expression, CASE, function, cast, window function), `aggregated`, or `opaque` (a construct the analysis
  does not classify: recursive CTE, PIVOT, table function, lateral, `COLUMNS()`, lambda, an unknown function or macro,
  an ambiguous or unresolved name, a star over a relation with no known columns). An opaque column lists every column in
  scope as a flagged superset with an `opaqueReason`, never a guess. Columns used only to filter, join, group or order
  are reported separately (`filterOnly`, `joinKeys`). The SQL is read from DuckDB's own parse tree, never matched as
  text, and the analysis feeds no node id, so retry and watermarks are unaffected. `pz lineage <node>[.<column>]
  [--upstream|--downstream] [--depth N] [--json]` (default: upstream for a node, both ways for a column; a source or
  sink is `connection.entity`); the MCP tool `pz_lineage` is always registered and returns metadata only. New codes
  PZ0630 (unknown node), PZ0631 (unknown column), PZ0632 (bad direction or depth).
- **Lineage in the manifest (`Pz.Contracts`, `Pz.Host`; analysis only).** `ManifestNode.Lineage` (`NodeLineage`,
  `LineageColumn`, `LineageInput`) is filled by `PzHost.AnalyzeAsync` with `BindSchemas` and absent from
  `.pz/target/manifest.json`. `LineageGraph` computes transitive upstream and downstream edges and resolves a name
  to a node and column; `LineageJson` writes the slice; `lineage.schema.json` describes both. `ISqlAstReader` gains
  `AnalyzeLineage`, which returns `Unavailable` by default.
- **`pz lsp`: a Language Server over stdio.** An editor that speaks LSP 3.17 gets, from the project the file belongs
  to (the nearest `project.yml` upward): diagnostics on open and save (each `PZ` code, with the 2.1 range, related
  locations and fingerprint), quick fixes from a diagnostic's `fixes[]` as `WorkspaceEdit`s (offered only while the
  buffer is the text that was analysed), hover (a pipeline's compiled SQL with its columns and upstream nodes; a
  `connections.yml` option's documentation from the connector's published schema), and completion for `ref()`,
  `source()` and `sink()` names and for `connections.yml` keys, `connector:` names and enum values. Positions are
  converted correctly for non-ASCII text (both sides count UTF-16 code units). Analysis is compile plus dry-bind,
  with environment variables as placeholders, so no extraction runs and no variable's value reaches the editor.
  Stdout carries only protocol frames; `--log <file>` redirects the server's own log. Analysis reads saved files,
  so diagnostics follow the last save. Adds `PzHost.PipelineSql`.
- **Sandbox runs: `pz run --sandbox [--slice N]` and the change report.** A sandbox is a real run of the selected
  flow (pipelines and checks included) that changes nothing real: every source read is capped at `--slice` rows
  (default 100, 1 to 100000), every sink output is written to a DuckDB file under `.pz/sandbox/<run-id>/` instead of its
  target (a pure retarget of the DAG before the connector registry and the planner exist, so no real sink connector is
  opened, backed by a `SandboxEscape` guard, PZ0551), cdc datasets are read as snapshots (no replication slot is
  touched), and state is read-only as in `pz test` (no watermark, sync token or schema baseline is written, no retention
  sweep, no `plan.json`). A sandbox has its own run root, so `pz runs`, `pz retry` and `pz clean` never see it. It writes
  `change_report.json` next to its `run_results.json` (`"command": "sandbox"`): the effects a real run would have
  (sink writes with strategy, keys and the real target; watermark and sync advancements; `effects.hash_inputs`, a stable
  core with no counts, timestamps or paths), the observed sink schemas against the last recorded schema, check results,
  up to 20 sample rows per sink (redacted columns replaced), and the plan (real versus sandbox strategy per edge). The
  report is information: the exit code follows node and check failures alone. `--log-format json` prints the report as
  one NDJSON line after the events. `pz run --sandbox` is refused with `--until-caught-up`; a bad slice is PZ0550.
  `RunMode.Sandbox`, `RunRequest.Slice`/`Samples` and `RunOutcome.Report` are new in `Pz.Host`; `Pz.Contracts` gains
  `ChangeReport`, `ChangeReportWriter`, `ChangeReportReader` and the `change_report` JSON Schema. `run_started` gains
  `mode` and `slice` (sandbox runs only) and a new `change_report_written` event follows `run_completed`; both are
  documented in the events reference and absent from every other run. `pz run --sandbox --compare` adds each real
  sink's row count (read through the sink connector's own read side, never written) and the delta to the sandbox's;
  a connector without a native read of the entity reports `unreadable`. The newest 5 sandbox runs are kept (older ones
  are swept when the next sandbox starts) and `pz clean --sandbox [--dry-run]` removes them all. The MCP `pz_run` tool
  gains `sandbox`, `slice` and `compare` and is now listed under `--allow-run` or `--allow-data`: a real run still needs
  `--allow-run`, `sandbox: true` needs either, and sample rows in the report and `compare` need `--allow-data`.
- **Diagnostics v2 and fix-its.** An error or warning in `--json`, in an MCP envelope and in `HostResult.Errors` may
  now carry `location` (file and range), `nodeId`, `related`, `params`, `fingerprint` and `fixes[]` (a title and range
  edits, total or not offered): all optional, written only when set, so a diagnostic without them has the bytes it always
  had, and the console text of every error is unchanged. Fixes exist for a `source()`/`sink()` call split across lines,
  a key or keyword argument one edit away from a name pz owns, an entity side declared on both surfaces (PZ0341, either
  direction), an incremental dataset feeding `strategy: append` (PZ0214: accept duplicates, or switch to merge when
  the output declares its keys) and a source read by several pipelines (PZ0349: read it once in a new
  `pipelines/stg_*.sql` and `ref()` it). `pz validate --show-fixes` and `pz compile --show-fixes` print the titles; the
  new MCP tool `pz_apply_fix` applies one fix's edits to all files or none (PZ0614 when the diagnostic is gone, the
  files changed or the choice is ambiguous). `Pz.Contracts` gains `DiagnosticRange`, `DiagnosticFix` and the other
  v2 records, `Fingerprint` and the schema members; `Pz.Host` gains `DiagnosticMapper`, `DiagnosticText` and `FixApplier`.
- **Manifest v2 (`Pz.Contracts`, `Pz.Host`; analysis only).** `PzHost.Analyze` returns more of what a project
  declares, all new members optional and absent from `.pz/target/manifest.json`, which is unchanged:
  `ManifestNode.Options` (an entity's read or write options, secrets removed by the connector schema's `writeOnly`
  marks at every nesting level; a connector with no schema keeps only location keys), `ManifestNode.OutputSchema`,
  `ManifestConnection.File` and `Entities` (declared `columns:` contracts), `Manifest.Connectors` (declared non-builtin
  packages), `Manifest.LockFile` (whether `pz.lock.json` exists), and `Manifest.CdcDatasets`. `ManifestJson.Write` writes
  a manifest as compact JSON, and `manifest.schema.json` describes the new members.
- **`PzHost.AnalyzeAsync` with `AnalyzeOptions.BindSchemas`** also dry-compiles the project in memory (no files,
  connectors or network; `extensions:` are loaded) and fills `OutputSchema` with each source load's and pipeline's
  columns and DuckDB types. A pipeline over an upstream without a `columns:` contract gets no schema and a notice;
  SQL errors (PZ0401) come back as errors next to the manifest.
- **`AnalyzeOptions.PartialOnCompileError`** returns a partial manifest (connections, entities, connectors, lock file,
  CDC datasets, notices, referenced variables, no nodes) next to the errors when a project loads but does not compile.
  Without it nothing changes: a compile error still returns no manifest.
- **`PzHost.RestoreFromLockAsync`** materializes the packages a committed `pz.lock.json` pins, without a project: the
  lock's requested packages resolve at their locked versions, each package must hash to the locked sha512 (PZ0327
  otherwise), and nothing is written to a lock.

## [0.25.0] - 2026-12-17

### Changed

- **DuckDB.NET 2.0.1 stable.** pz now depends on the released DuckDB.NET 2.0.1 binding instead of 2.0.1-preview.1.
  DuckDB itself stays 2.0.1, so storage files and query behaviour are unchanged.

### Added

- **`Pz.Host` and `Pz.Contracts` NuGet packages (experimental API).** `Pz.Contracts` is the wire shapes (`run_results.json`,
  manifest, run events, connector listing, MCP envelope, diagnostics) with byte-stable writers, AOT-safe readers and JSON
  Schemas, and has no dependencies. `Pz.Host` is the in-process host the CLI and MCP server share (`PzHost.Open`,
  `ProjectSession.Compile`/`PlanAsync`/`RunAsync`, `PzHost.Analyze`); it carries the engine and builtin connectors as
  private assemblies and declares their third-party packages as ordinary dependencies. Every public `Pz.Host` type is
  `[Experimental("PZHOST001")]`: using it means suppressing that diagnostic, and the surface may change between releases.
  Nothing changes for `pz` users.
- **Builtin connector schemas mark credential options `writeOnly`.** Every password, token, secret, key id, account key
  and connection string in the builtin connectors' connection schemas now carries JSON Schema `"writeOnly": true`, so the
  schema `pz_connector_reference` returns tells an agent or UI which fields to treat as secrets. Validation is unchanged.
- **Every failed node carries a failure class and fingerprint.** `run_results.json` `nodes[].error` gains `class`
  and `fingerprint`, the NDJSON `node_completed` event gains `errorClass` and `errorFingerprint`, and `pz_run` and
  `pz_run_results` `nodes[].error` carry both, so a consumer can group failures without parsing message text. The class
  is `<kind>` or `<kind>:<detail>` from a closed vocabulary (`config`, `connector:<code>`, `connector_host`,
  `duckdb:<type>`, `io`, `network`, `timeout`, `cancelled`, `check`, `breaker_open`, `engine`); the fingerprint is
  `fp1:` plus 16 hex characters of a hash of the error code, class, node kind and connector type, independent of node
  name and project. Successful nodes are unchanged. The SQL Server run-artifact store keeps them in the payload column
  (no migration) and now also reads a node's error back.
- **`pz mcp --allow-data`: an agent can see rows.** It registers `pz_preview` (a redacted sample of one node, from a
  finished run or `fresh`, with `pz preview`'s defaults and bounds) and `pz_staging_query` (one read-only `SELECT` over a
  run's `staging.*`, the same as `pz staging query`). The flag is separate from `--allow-run` because these rows enter
  the agent's context and its model provider; without it the tools are absent from the list. `pz mcp init --allow-data`
  writes the flag into the generated client entries.
- **`pz_staging_query` refuses a run that has redacted columns (PZ0612).** A query cannot carry a node's `redact: true`
  mark to what it returns, so under `--allow-data` the agent gets the error, naming the nodes, instead of the values;
  `pz_preview` masks them. A run without a preview index (written by an older pz) is refused too. `pz staging query`
  on the CLI is unchanged.
- **`pz_runs`**: the run history over MCP (`run_id`, `command`, `status`, `started_at`, `finished_at`, `duration_ms`,
  node counts), the facts `pz runs --json` prints. Always registered; metadata only.
- **`pz_run` takes `select` and `vars`**, the MCP counterparts of `--select` and `--vars`.
- **`--json` on `pz validate`, `compile`, `plan`, `ls`, `connectors` and `state show`.** Stdout holds exactly one
  line, the MCP envelope (`ok`, `result`, `errors[]`), with the same `result` as `pz_validate`, `pz_compile`, `pz_plan`
  and `pz_state`; the compile notes and warnings that text mode prints ride inside it as `notices` and `warnings`
  (the verify tools gain them on the CLI only: `pz_validate` and `pz_plan` bytes are unchanged). Exit codes and side
  effects (`.pz/target`, `plan.json`) are as in text mode. `ls` returns `{nodes:[{id,name,kind,dependsOn,tags,file}]}`
  in topological order; `connectors` returns `{connectors:[{name,package,version,builtin,sdk,capabilities,tiers}]}`;
  `state show <key> --json` keeps only that key's entries.
- **`pz explain <code>` and `pz_explain`: every error code, offline.** `pz explain PZ0214` (also `pz0214` or `0214`)
  prints the code's name, area, and what triggers it and how to fix it; `--all` lists every code, and `--json` prints the
  MCP envelope (`result: {code,name,area,description}`, or `{codes:[...]}` for `--all`). `pz_explain(code?)` is the
  same lookup over MCP, always registered; with no `code` it returns the whole catalog. An unknown code is PZ0613 with
  the nearest code suggested (exit 2). The catalog is generated from `PzErrorCode.cs`, whose 26 undescribed codes now
  have descriptions.

## [0.24.0] - 2026-12-07

### Breaking

- **Postgres CDC sync tokens have a new form, and an older pz refuses them.** A run now stores
  `<lsn>@<slot>#tl<timeline>.<begin>.<system id>`: the LSN is the end of the last delivered transaction, and the
  suffix names the server timeline whose WAL holds it, where that timeline began, and the cluster's system identifier. pz 0.23.0 and earlier read the suffix as part of the
  slot name and stop with "was read from replication slot '<slot>#tl...', but the dataset now reads replication slot
  '<slot>'": that means a newer pz stored the dataset's position, not that `sync.slot` changed. Migration: upgrade
  every pz that runs a Postgres CDC dataset together, and do not go back below this version once a run has stored a
  token. Tokens from older pz still read: the first poll from one delivers its last transaction once more, then every
  poll is exact.
- **Npgsql 11.** The Postgres connector moves from Npgsql 10.0.3 to 11.0.0 (Npgsql 10 cannot read a timeline
  history file). Connection strings and options are unchanged.

### Fixed

- **A Postgres CDC poll delivers each change once.** Every poll re-read the previous run's changes (and an idle
  run re-read them all), because replication started at the slot's confirmed position, which trails the stored
  token by one run. A poll now starts at the stored position. Targets were right before (CDC feeds only merges), but
  row counts were doubled, a quiet table never read zero rows, and a soft delete's `_pz_deleted_at` moved on every
  replay. A run that fails before its token is stored still delivers its changes again next run. A stored position
  past the server's WAL (a restored or failed-over source) is now refused, instead of skipping the changes written
  up to it.
- **A Postgres CDC poll refuses a source whose history forked before its position.** After a failover to a replica
  that had not received every change, a point-in-time restore, or a major upgrade, the server's WAL past the fork
  holds other transactions, and starting at the stored position would skip some of them silently. The poll checks the
  stored timeline against the server's (`IDENTIFY_SYSTEM`, `TIMELINE_HISTORY`, both allowed to a REPLICATION role)
  before it streams, and refuses with what to do: empty the tables the dataset feeds (a merge never removes rows the
  server no longer has), then run with `--full-refresh`. A failover that kept the position polls on, and the token
  moves to the new timeline with its next change. A position read on another cluster (a rebuilt or replaced server,
  a dump and restore) is refused the same way. A slot lost in a failover now says so.

## [0.23.0] - 2026-12-02

### Breaking

- **The SQL Server state schema is at version 4** (`runs.command`, so `pz retry` can look past a `pz test`
  there too). The first `pz run` with this pz migrates the store; from then on an older pz refuses it
  (PZ0519, newer than this build understands). Migration: upgrade every pz that shares the store together, then
  run `pz run` once. Runs recorded before the migration carry no command: `pz runs` shows `?` for them, and
  `pz retry` still retries the newest such run, with a note that it cannot tell whether it was a test.

### Changed

- **A Postgres cdc first run no longer drops a replication slot it finds.** With no position stored for the
  dataset, an existing slot may be another environment's or state store's, so the run fails, permanent:
  "replication slot '<slot>' already exists, and this state store has no position for '<source>.<dataset>'
  ...", naming `sync.slot` and how to drop an orphan. `--full-refresh` still drops and recreates the slot when
  it is the store's own: the slot the discarded token was read from, and only when no other reader has
  confirmed the slot past that token. Within one run, a retry recreates a slot an earlier attempt created.
  Migration: give each environment (each state store) its own slot with `sync.slot`. Where two environments
  already share a slot, both have lost changes: keep the slot name in one, set a distinct `sync.slot` in the
  other, and run each once with `--full-refresh`. An orphan left by a crashed run is removed with
  `pz cdc drop --force <source>.<dataset>`.
- **A Postgres cdc sync token names its replication slot** (`<lsn>@<slot>`, was the bare LSN), so pointing
  `sync.slot` at another slot never makes that slot the store's own: a poll refuses, naming both slots, and a
  full refresh treats the new slot like a first run would. A token stored by an earlier pz (a bare LSN) still
  works, and is replaced by one in the new form the next time a run reads a change; until then the slot it came
  from is unknown, and the confirmed-position check below is what guards it.
- **A Postgres cdc poll refuses a slot confirmed past its stored position.** When another reader has
  consumed changes from the slot that this store never read, the poll fails, permanent, instead of streaming
  on and skipping them: "replication slot '<slot>' was confirmed past this state store's position ...". Give
  this environment its own slot with `sync.slot` first, then run with `--full-refresh` to resync (a full
  refresh on the shared slot would drop the other reader's slot).
- **`pz cdc drop` refuses a slot the state store cannot show is its own** (PZ0548): one that exists while the
  store holds no position for the dataset, holds a position read from another slot, or holds a position another
  reader has confirmed the slot past. `--force` drops it anyway. A store dropping its own slot, and a drop with
  no slot to drop, work as before. SQL Server datasets, whose drop changes nothing server-side, are not refused.
- **`pz test` is read-only**: it records its own run (its run directory, or its SQL Server run rows and
  events) and changes no state. A cdc dataset is read as a full plain snapshot (no replication slot is
  opened, created, dropped or confirmed), so testing a large cdc table scans the whole table. An incremental or
  feed dataset reads from its stored position, the delta a run would read, and that position does not advance.
  Schema baselines are compared but never written (`on_source_drift: fail` still fails a test on drift, and a
  first sight records nothing), no watermark or sync token advances, no retention sweep runs, and
  `.pz/target/plan.json` keeps the last run's plan. A test never migrates or creates a SQL Server state schema:
  on a store that is not at this pz's version it refuses (PZ0549) and says to run `pz run` once. Known
  exception: a Kafka source still commits its consumer-group offsets during a test. Migration: a workflow that
  relied on `pz test` to seed baselines or advance state runs `pz run` instead.
- **`pz retry` looks past `pz test` runs**: a test's `run_results.json` carries `"command": "test"` (a run's
  carries no `command` key), the SQL Server store records the command in `runs.command`, and retry picks the
  newest run that is not a test. `pz runs` shows the command (a `COMMAND` column, and `command` in `--json`,
  `?` and null when unknown), and so do the MCP `run_results` and `state` tools (`command`, and
  `latest_run.command`). `pz schema accept` still reads the newest run, tests included, so drift a test found
  can be accepted.

### Fixed

- **A first `pz test` from a second state store no longer drops a replication slot another store reads.** A
  test from a fresh environment recreated the shared Postgres slot, and the environment that owned it silently
  lost every change made before the test. A test also no longer reseeds schema-drift baselines, advances the
  watermark of a dataset with no sink downstream, or sweeps earlier runs' staging databases.
- **A Postgres cdc run from a second state store no longer costs the slot's owner its changes.** A first
  `pz run` from another environment dropped and recreated the shared slot, and the owner silently lost every
  change made before it; after that, two stores sharing one slot kept losing each other's changes on every run.
  Both now stop with a message (see Changed).
- **A Postgres cdc first run whose snapshot is not committed leaves no slot behind.** A snapshot that fails,
  stops part-way or is cancelled drops the slot it created, and a run whose snapshot token was not persisted
  (the ingest, a sink, a check or a drift gate failed, or the snapshot's own drop failed) drops it after
  advancement, with a note naming the slot. The next run snapshots again instead of being refused. A slot is
  left behind only when the process dies before that cleanup, or when the cleanup's drop fails too; its note
  and the next run's refusal name the slot and `pz cdc drop --force`.

### Added

- **`DatasetSpec.DiscardedSyncState`** (connector ABI, additive; PCP `DatasetSpecMsg.discarded_sync_state`): the
  sync-state token `--full-refresh` discarded, so a change-capture source can tell server-side state the store
  owns from state another store may be reading. An older host sends nothing, which reads as null (no token).
- **`ChangeCaptureStatus.Exists` and `ChangeCaptureStatus.OwnershipConflict`** (connector ABI, additive):
  whether the server-side state exists (null when the connector creates none of its own), and, given a stored
  token, why that state is evidently not the token's. `pz cdc drop` and the run's snapshot cleanup act on them.

## [0.22.1] - 2026-11-24

### Fixed

- **`pz connector test`'s `nested-columns-write` vector skips when the probe's output refuses the nested batch**
  with a permanent error (a table without those columns, a container keyed on another column, a store whose
  arrays cannot hold null elements), instead of failing. Only a config-coded refusal skipped before, so a
  connector writing to a real destination with its own schema failed the vector while working as designed.

## [0.22.0] - 2026-11-24

### Changed

- **sftp writes through DuckDB**: every sftp output is now written by DuckDB to a local file and uploaded
  (temp name, then rename), instead of by pz's own csv/json/parquet writers. Output now matches what
  localfiles writes byte for byte (csv timestamp and number formatting change accordingly), parquet carries
  decimals and nested columns, and xlsx and json `layout: array` outputs work on sftp. Migration: a consumer
  that relied on the old csv formatting sets `engine.force_universal: true`, which keeps the previous writers.
- **sftp reads nested parquet**: lists, structs and maps (DuckDB's fixed-size arrays included) read back with
  every null in place, where the reader used to flatten them to their leaf columns.
- **A STRUCT, LIST, MAP, UNION or VARIANT column written to CSV, TSV, xlsx or SQLite is now JSON text**
  (`{"a":1,"b":"x"}`, `[1,2]`, `{"k":1}`) instead of DuckDB's literal syntax (`{'a': 1, 'b': x}`, `{k=1}`),
  which nothing but DuckDB could read and which dropped the quotes around strings. Migration: a consumer that
  parsed the old literal form reads JSON instead; to keep the old text, cast in the pipeline
  (`rec::VARCHAR`).

### Added

- **Spool tier** (`ISpoolingSink`, connector SDK, additive; `SpoolWrites` capability): a sink DuckDB cannot write
  to directly names a format, and the engine COPYs the staged output to local files under the run directory, one
  per `partition_by` folder (rendered from the column's UTC value), for the sink to deliver. `plan.json`, `pz plan`
  and the `node_completed` event's `strategy` report it as `spool`. Over PCP it is two new RPCs, `TrySpool` and
  `CommitSpool`, called only on a connector that declares `SpoolWrites`; the C# SDK serves them for any sink
  implementing `ISpoolingSink`, and the Rust SDK through `SinkConnector::try_spool` and `Sink::commit_spool`
  (defaulted trait methods).
- **`pz connector test` vectors `nested-columns-write` and `spool-commit`**, run for a connector declaring
  `NestedTypes` or `SpoolWrites` (a write: probe whose output refuses nested columns with a config error skips).

- **STRUCT, LIST, MAP and fixed-size ARRAY columns cross pz's Arrow path**, nested to any depth over the flat
  types. An Arrow source (every out-of-process connector) can now emit them and they land as DuckDB's nested
  types, instead of being flattened to JSON text. On the way out, a sink receives them only when it declares the
  new `NestedTypes` capability (connector ABI, additive); for any other sink the output still fails `PZ0546`
  before anything is written, now saying the sink does not accept nested columns, with the same
  `col::JSON::VARCHAR` hint. VARIANT, UNION and FLOAT or narrow-integer leaves stay refused (`PZ0546`).
- **The `http` sink writes nested columns as JSON**: a STRUCT or MAP as an object (map keys as their text), a
  LIST or ARRAY as an array, at any depth, in `json_array` and `ndjson` bodies alike. A nested merge key is
  refused before any request.
- **The `postgres` sink writes nested columns**: a LIST or ARRAY of a flat type as a postgres array of that type
  (`bigint[]`, `text[]`, `numeric(38,9)[]`, `timestamptz[]`…, null elements kept), and a STRUCT, MAP or list of
  nested values as `jsonb`. A missing target is created with those types; an existing one is checked against
  them (`schema_policy: fail_on_change` compares an array's element type).
- **The `sqlserver` sink writes nested columns** as their JSON text in `nvarchar(max)`, readable with
  `JSON_VALUE`/`OPENJSON`, through append, replace and merge; an existing text column of any width is accepted.
- **`NativeCopy.NestedAsJson`** (connector ABI and PCP, additive): a native copy into a destination without
  composite types asks the engine to hand it STRUCT, LIST, MAP, UNION and VARIANT columns as DuckDB `JSON`.
  The mysql and sqlite sinks set it, and so do the file sinks for csv, tsv and xlsx. In the Rust SDK it is
  `NativeCopy::nested_as_json` (a new public field: a struct literal needs `..Default::default()`).
- **The file sinks' own writers (localfiles, sftp, gcs, azureblob) write nested columns** when a write takes the
  Arrow path (sftp always; the others under `engine.force_universal` or when they decline the native copy): json
  as objects and arrays, csv/tsv as JSON text byte-identical to the native copy. Their parquet writer refuses a
  nested column before writing anything, naming it — it cannot tell a null list from an empty one — so write json
  or csv there, or cast. A native parquet copy still writes real nested parquet.
- **`columns:` contracts take nested types**: `varchar[]`, `int[3]`, `struct(name varchar, tags varchar[])`,
  `map(varchar, bigint)`, nested freely over the flat types. They type a read end to end: json files and http
  records by their objects and arrays, csv, tsv and xlsx cells by their JSON text (what pz writes there), on the
  native scan and the universal readers alike, so pipeline SQL can index `tags[1]` or `person.name`. A type that
  does not parse is the new **PZ0368** at load, for every bad column, instead of the connector schema's PZ0301 or a
  PZ0500 under `pz run`. `ColumnContractType` (connector SDK, additive) is the one parser, with `ValueFromJson` for
  readers.
- **`ArrowCell`** (connector SDK, additive): a sink reads any cell, nested included, as JSON (`WriteJson`,
  `ToJson`) or as boxed .NET values (`GetValue`: a struct as a field-ordered dictionary, a list as a list, a map
  as key/value pairs).
- **`ArrowBatchBuilder` builds nested columns** (connector SDK, additive): `AppendRow` takes a .NET enumerable for
  a list or fixed-size list, an `IReadOnlyDictionary<string, object?>` (or `object?[]` in field order) for a
  struct, an `IDictionary` for a map, nested to any depth with nulls at every level; `AppendFrom` copies nested
  Arrow cells. A value of the wrong shape fails naming the column.
- **A postgres array column reads as a DuckDB list** (`integer[]` → `INTEGER[]`, `text[]` → `VARCHAR[]`, and so on
  for every type pz reads), NULL elements kept, instead of failing as "outside the v0 type matrix".
  `DataReaderSource` gains overloads taking an array-element resolver for providers that report array columns
  only as `System.Array`.
- **TestKit: `Nested_columns_are_written_when_NestedTypes_is_declared`** writes struct, list, fixed-size list, map
  and list-of-struct columns with a null at every level to a sink that declares `NestedTypes`, through a new
  `NestedOutput` hook. A connector that declares the capability without overriding `NestedOutput` sees it
  skipped, with a message.

### Fixed

- **A nested column written to MySQL lands as JSON text** (readable with `JSON_EXTRACT`) instead of failing
  with DuckDB's "MySQL does not support composite types".

## [0.21.0] - 2026-11-23

### Added

- **`variant: [<column>, …]` lands JSON as DuckDB's `VARIANT`**, on any read, in YAML or as a `source()` kwarg.
  Each named column of JSON text becomes `VARIANT` right after the land, so pipeline SQL reads fields directly
  (`payload.user.name::VARCHAR`, `unnest(payload.data::VARIANT[])`) instead of `json_extract` on text, and a field
  added or removed upstream is no longer schema drift. It works the same for a native scan and for rows that
  arrived over Arrow: an Http page's `payload`, a document store's JSON column, a CSV column of JSON. On a JSON
  file (localfiles, s3, gcs, azureblob), `variant: [record]` lands each object whole as one `record` column
  instead of auto-detected columns. Naming the incremental cursor is `PZ0367`; a named column that was not
  landed, is not text, or has rows that are not JSON fails the read with `PZ0547`, which counts those rows and
  never quotes them. Declaring it changes the read's node identity, so the first run after adding it extracts
  again.

### Fixed

- **An output with a column pz's Arrow path cannot carry now fails `PZ0546` before anything is written**, instead
  of an unexpected engine failure (PZ0500) partway through the drain. It applies to every sink that receives rows
  over Arrow (Postgres, SQL Server, MySQL, Http, every out-of-process connector), not to native copies (files,
  DuckDB-family). Those columns are STRUCT, LIST, MAP, VARIANT, ENUM, TINYINT, SMALLINT, unsigned integers,
  FLOAT, BLOB, TIME, INTERVAL and nanosecond/millisecond/second timestamps. The error names every such column
  with its DuckDB type, and its hint gives the cast that fixes each one (`rec::JSON::VARCHAR`, `qty::INTEGER`,
  `f::DOUBLE`, …).
- **A failed check over a table with such a column reports its sample rows** (as DuckDB's text) instead of
  failing the run with an engine error, and `duplicates: latest`, the CDC deletes guard and the redact-mark
  check (PZ0403) no longer fail on them either.
- **A framework-dependent out-of-process connector starts when .NET is installed outside its default location.**
  pz now passes `DOTNET_ROOT` (and `DOTNET_ROOT_X64`/`DOTNET_ROOT_ARM64`) to the connector process; before, the
  child exited at once with "You must install or update .NET" and the handshake failed (PZ0356). Native AOT and
  self-contained connectors were never affected.

## [0.20.0] - 2026-11-23

### Breaking

- **pz runs on DuckDB 2.0.1** (DuckDB.NET 2.0.1-preview.1, the only 2.0.1 binding published so far). What changes for a project:
  - A DuckDB database file pz creates (the `duckdb` sink, and each run's `staging.duckdb`) is in DuckDB 2.0's
    format, which DuckDB 1.5 cannot open. Existing 1.5 files are read and written in place and stay readable by
    1.5. Migration: if other tools still on DuckDB 1.5 open a file the `duckdb` connector creates, set
    `storage_version: v1.5.0` on that connection before the file is first created.
  - Extensions listed under `extensions:` in `project.yml` are installed for DuckDB 2.0.1, so a community
    extension must be published for that version. Until it is, the run fails with `PZ0402`. Query.Farm's
    extensions (`crypto`, `rapidfuzz`, `hashfuncs`, `lindel` and others) are distributed for DuckDB 2.0 from
    Query.Farm's own repository, not the community one, and refuse to load when installed from it.
  - The `motherduck` connector fails until MotherDuck's extension supports DuckDB 2.0.1: it refuses to attach
    (`PZ0311`, "not yet supported"). Migration: stay on the previous pz release for MotherDuck projects.
  - Contract-less csv/json integer columns beyond int64 are detected as `HUGEINT` and lose nothing, so the
    `PZ0523` lossy-integer warning now fires only for whole numbers beyond 2^53 written as decimals.
- **quack: `strategy: merge` is a real `MERGE INTO` on the server, so a batch must carry every target column.**
  The old merge pulled the whole target through the client and recreated it, which dropped its constraints and
  indexes and nulled any column the batch omitted on matched rows. The batch is now shipped into a scratch table on
  the server and merged there in one transaction: only the batch crosses the wire, and the target keeps its
  constraints, which the server enforces. Migration: a pipeline whose batch omits a column of its quack merge target
  now fails (`table "…" has N columns but M values were supplied`); select every target column, `null` for the ones
  it does not have.

### Added

- **`pz staging query --run <id> --sql "<select>"` runs one read-only SELECT against a finished run's staging**, so
  you can join and filter what a run staged (why a pipeline produced 0 rows, what a source actually landed) instead
  of sampling one node with `pz preview`. Tables are `staging.<name>`. It prints a table, or with `--json` exactly
  one object (`runId`, `columns`, `rows`, `limit`, `truncated`) with cells formatted as `pz preview --json` formats
  them, so PipelineX can run it as an agent job. The query runs in the session `pz preview --run` reads with: the
  file attached read-only, filesystem and network access off, configuration locked, so it can read the run's tables
  and nothing else. `--limit` is 1-500 (default 50). `redact: true` marks are not applied, since a query can join
  and rename columns. `PZ0543` (no such run, cleaned, still running), `PZ0544` (option rules), `PZ0545` (the SQL did
  not run).
- **merge: `duplicates: fail | latest` and `order_by:` decide what happens to duplicate keys in one batch.**
  Without them a merge keeps an arbitrary row per key and warns (`PZ0522`). `duplicates: fail` fails the node
  (`PZ0541`) before anything is written. `duplicates: latest` with `order_by: [col, ...]` keeps the row with the
  highest values (NULLs lowest) and fails (`PZ0542`) when an `order_by` column is missing or when rows that differ
  tie for the top. Both are merge-only, are declared on either write surface, and work with every sink connector:
  the engine applies them before the write. Outputs that declare neither keep their node ids.
- **duckdb: `storage_version:` on a connection** sets the on-disk format a database file is created in, so a file
  other tools read can stay openable by an older DuckDB (`storage_version: v1.5.0`). It never rewrites an existing
  file; a pin below the format an existing file already uses fails the run, because DuckDB cannot lower it.

### Fixed

- **A watermark bound over a `timestamptz` (`updated_at > {{ watermark(...) }} - interval 2 hour`) is no longer
  refused as volatile (`PZ0224`) on DuckDB 2.0.** DuckDB 2.0 marks the timestamptz overloads of `+`, `-`,
  `date_trunc` and similar functions as depending on the session time zone, and the determinism check counted
  that against the whole operator. Both sides of the comparison run in the run's one DuckDB session, so the time
  zone cannot differ between them; such overloads no longer count. `now()`, `current_timestamp`, `random()` and
  `age()` are still refused.

## [0.19.0] - 2026-11-16

### Breaking

- **pz now targets .NET 11 (`net11.0`, SDK 11.0.100).** The `pz` tool, and the published `Pz.Connectors.Abstractions`,
  `Pz.Connectors.Toolkit`, `Pz.Connectors.TestKit` and `Pz.Connectors.Sdk` packages, target `net11.0` only.
  Migration: install the .NET 11 SDK to install or build pz. An external connector must retarget to `net11.0`
  before taking these packages' next version; connectors already built on an earlier SDK keep working, since the
  engine talks to them over PCP, not in process.

### Fixed

- **s3, gcs: `pz validate --connect` no longer promises a probe "in a later version".** Both connectors' connection
  check said a deep probe "arrives with pz validate --connect in a later version", but that check is what
  `pz validate --connect` runs. It now says that connectivity is not probed and is verified at run time.
- **postgres, sqlserver: refusing an option a change-capture dataset cannot take no longer cites a `table` option**,
  which no longer exists; the message says the dataset reads its entity's table directly.
- **postgres: range partitioning over an extreme double or decimal range no longer overflows.** Boundaries were
  computed as `min + (max - min) * i / n`, which threw for a decimal range near `decimal.MaxValue` and produced
  infinite boundaries for a double range near `double.MaxValue`. They now divide before multiplying, as the
  sqlserver connector already did, and both connectors share that arithmetic.
- **`rate_limit:` on a connector that cannot pace is reported once per connection.** A connection both read and
  written raised PZ0317 twice, once per direction; the message now names the connection.
- **sqlserver: `partitions:` no longer rounds a fractional or boolean value.** A run that skipped `pz validate`
  read `partitions: 3.7` as 4 and `partitions: true` as 1; both are now refused with the same "must be an integer"
  error postgres gives, and the two connectors share that parse.
- **sftp: parquet writes keep microsecond timestamps.** The universal-tier parquet writer declared timestamp columns
  in a way Parquet.Net stores at millisecond precision, so `12:30:15.123456` landed as `12:30:15.123`. They are now
  written as microseconds, like the localfiles, azureblob and gcs parquet writers.

## [0.18.0] - 2026-11-09

### Breaking

- **`column_pointers` is a reserved read option name, on every connector.** pz writes it itself from the contract
  columns' `pointer` entries, so an option of that name written by hand is now PZ0101, whichever connector the dataset
  uses: in `read:` when `connections.yml` loads, as a `source()` argument when the pipeline compiles.
  *Migration:* rename such an option.

### Added

- **http: `export.idempotency_key_header`.** Name the header an API reads an idempotency key from (for example
  `Idempotency-Key`), and the export start request carries one: a UUID-shaped key derived from the run id, the node
  id, the partition and the start request itself (a `for_each` item's values are part of it when the start request
  uses them; items whose start requests are identical share one key), with no clock or
  randomness in it. Every engine retry of the node in the same run sends the same key, also after midnight, since
  `{{ run_date }}` renders from the run's start, so an API that honours it returns the job a start answered `5xx`
  already queued, instead of leaving that job orphaned and starting another. Another run, node, item or request gets
  another key. Only the start carries it; polls, downloads and cancels do not. The header must be a
  valid request header name that pz or the HTTP stack does not set itself (not `Authorization`, `Content-Type`,
  ...). Without the option nothing changes.
- **Connector ABI: `IRunContextAware` and `ConnectorRunContext(Run, Node) { StartedAt }`** (additive). The engine
  hands an opened source or sink the run id, its node id and the run's start time, once, after `OpenAsync` and before
  any plan, read or write call, like `UseOperationGate` and `UseNotice`. A `pz validate --connect` pass gets a scope of
  its own with no node. Use it to scope state kept past one open to the run, or to derive a value every retry of the
  node repeats. Out-of-process connectors receive it too: the PCP requests that open a source or sink carry an optional
  `RunContextMsg`, and the C# SDK hands it to the connector's `IRunContextAware` (an older host sends none, an older
  connector ignores it). The host starts one connector process per open, so state a process keeps in memory (a
  sign-in refusal) still lasts one node, not the run.
- **Connector ABI: `IScopedConnectionCheck`** (additive). A connector may check its connection inside a run or
  validation pass: `pz validate --connect` calls it with the pass's `ConnectorRunContext`, the same one its schema
  probes get, so a refused credential is tried once per pass instead of once for the check and again for the probe.
  The http connector and the PCP host implement it; `CheckRequest` carries the context over PCP.
- **Connector ABI: `ISkippedReadPartition`** (additive). A partition whose read a rule of the dataset's own config
  skipped, in whole or in part (an http `on_status` rule with `action: skip`), names the rule in `SkippedBy`. On any
  node that would commit a watermark or a sync token (an incremental dataset, YAML or SQL-declared, first run and
  `--full-refresh` included; a feed read, in or out of process; a CDC read) the engine fails the node with the new
  permanent error **PZ0540**, naming the rule, and commits nothing the read produced: neither the watermark nor the
  sync token moves, no sink receives the rows, and no partition is recorded as done. It asks when a partition's read ends and before it
  stores each checkpoint, so a checkpoint past a skip is never stored; a checkpointing partition must report the skip
  no later than the first checkpoint it offers after it. On a full read that commits neither, a skip is a success, as
  before. A read
  that found no rows, or an http `on_missing: skip` 404, does not count as skipped. The http JSON, file and
  `for_each` partitions implement it. Over PCP, `ReadStatsResponse.skipped_by` carries the report from an
  out-of-process partition; a host that cannot read it (the call failed for any reason but `UNIMPLEMENTED`) fails the
  read transiently instead of assuming nothing was skipped.
- **Toolkit: `QueryString.WithSecret`** (additive): sets a secret query parameter after removing every pair whose
  decoded name matches in any letter case.
- **Toolkit: `CachedTokenAuthenticator.RunScope`** (additive). A refused sign-in is remembered for authenticators
  with the same credential and the same run scope; null shares one scope for the process, as before.
- **Connector ABI: `PzConnectorErrorCodes`.** Two well-known values of `PzConnectorException.Code` (additive; the code
  already crosses PCP). `config` marks a refusal of the config: the engine reports it as PZ0301 naming the connection
  and dataset or output. `unhandled` marks a connector's own unhandled exception, which the C# SDK now codes so: a
  defect, never a config error. The Rust SDK gains `CONFIG_CODE` and `PzError::config`. Every builtin codes its
  config refusals `config`.

- **Connector ABI: `IDatasetConfigValidator`.** An optional source capability that checks one dataset against its
  connection, offline. `pz validate` calls it once per dataset after the connection's own check and reports every
  error with the dataset named. A connector that does not implement it is validated as before; process-hosted
  connectors do not offer it yet. The http connector uses it for pagination that clashes with the connection's
  headers or sign-in.
- **http: watermark formats, epoch timestamps and nested contract columns.** Four dataset `read:` options.
  - `watermark_format` sets how a timestamp cursor renders in `{{ watermark }}` and `{{ window_upper }}`: `iso8601`
    (the default, unchanged), `epoch_s`, `epoch_ms`, `date`, or a custom format of the letters `y M d H m s f` (for
    example `yyyy-MM-dd HH:mm:ss`; quoted text may not hold `\` or `"`). The lower bound is floored to the format's
    unit and the upper bound is rounded up to the next one, so a window is never under-covered. An epoch value that is
    a whole JSON body value is sent as a number. A `date` cursor takes only `date` or a date-only custom format;
    numeric and text cursors refuse the option. A unit of a day or longer (`date`, `yyyy-MM`, `yyyy`, ...) re-reads up
    to that whole unit on every run or window; into an append sink those rows land again, which `pz validate` reports
    as a PZ0364 warning for an incremental http dataset whose cursor is not a date. Rounding past 9999-12-31 is a permanent error.
  - `watermark_time_zone` (an IANA id, default UTC) makes `date` and custom formats render, floor and round up in
    local wall time. Across a DST change a bound that falls in a skipped or repeated hour moves to the safe side in
    3-hour steps (earlier for the lower bound, later for the upper), so the window only grows; a transition that no
    step within 48 hours clears is a permanent error, never a narrower window. It is refused with
    `iso8601` and the epoch formats, with a format that writes `Z` or `UTC`, and on date cursors.
  - `epoch_unit: s | ms` reads JSON numbers in `timestamp` contract columns, raw `cursor_type: timestamp` cursors
    and `for_each` item fields as epoch time; strings are still parsed as text. Values that look like the other
    unit are refused: under `ms`, anything before 1973-03-03 (below 1e11) except exactly `0`, which is the epoch
    itself; under `s`, anything after 3000-01-01.
    Without the option, an epoch number fails with a message naming `epoch_unit`.
  - A contract column's long form takes `pointer`, a JSON pointer into the record:
    `status: { type: varchar, pointer: /fields/status/name }`. It works for JSON pages and JSON files, with `redact`,
    and on the incremental cursor column; changing a pointer changes the SourceLoad node id. It is refused on a
    column filled from a `for_each` field and with csv/tsv/xml files. On any other connector it is PZ0301, both in
    `pz validate` and when `pz run` opens the source (a connector opts in by listing `column_pointers` in its dataset
    schema; an external connector with no schema is refused). pz writes that `column_pointers` option itself:
    writing it by hand, in `read:` or as a `source()` argument, is PZ0101 on every connector (see Changed).
- **http: sign in with a refresh token.** `auth.type: oauth2_refresh_token` takes `token_url`, `client_id`,
  `refresh_token`, and optionally `client_secret` (omit it for a public client), `client_auth` (`body` or `basic`;
  `basic` needs a secret), `scope`, `params` and `rotation`. It exchanges the refresh token for access tokens with
  `grant_type=refresh_token` and otherwise behaves like `oauth2_client_credentials`: the same token cache, 401
  handling, `token_url` rules and `proxy`/`tls`. pz cannot store a new refresh token, so `rotation` says what happens
  when the token response returns a different `refresh_token`:
  - `refuse` (the default): the read fails with the permanent error `PZ0366` and the new access token is not used,
    because the provider may already have revoked the configured token.
  - `ignore`: the new access token is used, the configured `refresh_token` stays in use for later refreshes, and a
    notice says the provider rotated it. Use it only for providers that keep old refresh tokens valid, such as
    Microsoft Entra and Google. If the provider does revoke the old token, the next refresh fails with `invalid_grant`,
    which is permanent.

  An `invalid_grant` answer says to authorize again and update `auth.refresh_token`. A `PZ0366` refusal, or an
  `invalid_grant`, `invalid_client` or `unauthorized_client` answer, is remembered for the rest of the run: later reads, writes and nodes
  using the same token fail at once without sending it again, so a provider's reuse detection never sees a replay. Any
  `refresh_token` or `client_secret` that the provider echoes in its error text is replaced with `***`.
- **http: sign in with a login request.** `auth.type: session` sends `login` (`path` relative to `base_url`, or
  `url`; `method` `post` or `get`, in any case; a literal `body` sent as JSON, as a form with `body_format: form`, or as a string with
  `content_type`; and `headers`), reads the token at `token_pointer` in the JSON response, and sends it on every API
  request as set by `inject`: `bearer` (the default), `{ header: <name>, prefix: <text> }`, or `{ query: <name> }`.
  - A query token is redacted from messages and is never stored in a checkpoint (matched by decoded name, in any
    case); a resumed read adds the current one.
  - A header or bearer token must be printable ASCII.
  - Set exactly one of `ttl` (`1s` to `30d`, for example `30m`) or `expires_in_pointer` (seconds in the login
    response).
  - The login must go to `base_url`'s origin or an `allow_hosts` host, and it uses the connection's `proxy` and `tls`.
    It never follows a redirect. Connection `headers:` are not sent on the login.
  - A form field that is empty (null, for example an unset variable) is a validation error.
  - A login answered `401` or `403` is a permanent error. pz makes one refused login per connection per run: later
    reads, writes and nodes in the same run fail at once without logging in again. The next run tries again, once,
    also inside a long-lived `pz mcp` server; so does each `pz validate --connect` pass (its check and its schema
    probes share one attempt) and each connection check made on its own.
  - `408`, `429` and `5xx` on the login are transient, with the login's `Retry-After` as the wait; on a `429` or
    `503` without one, the connection's `retry_after` header supplies it.
  - A `401` from the API on a session that worked before is transient, and the engine's retry logs in again.
    `reauth_status` (any 4xx except `407` and `429`) lists more statuses that mean the session expired, for example
    `[419, 440]`. `401` always counts: a list adds to it and never replaces it. Any other status, `403` included, is
    not treated as an expired session unless it is listed.
- **http: status rules and a configurable Retry-After header.** `on_status` on a dataset is a list of rules
  `{status, body_contains, action, retry_after}` that classify non-2xx responses before the built-in rules (408/429/5xx
  transient, the rest permanent). `status` is a code from 400 to 599, `4xx`/`5xx`, or a list of those; `body_contains` is
  a plain substring matched without regard to case (a file download matches the first 64 KiB of the error body). The
  first matching rule wins. `action: transient` makes the response retryable, for example GitHub's `403` secondary rate
  limit; its wait is the response's `Retry-After`, else the connection's `retry_after` header, else the rule's
  `retry_after` (a duration up to `600s`), else the engine's backoff. A transient rule that matches an export's start
  request fails the read instead, because a retry would send the start again and could create a second export job.
  The built-in classification of the start is unchanged: a `5xx`, a dropped connection or a timeout stays transient, so
  the engine's node retry begins a new job.
  `action: permanent` fails the read with the rule named. `action: skip` ends the read with a notice saying 0 rows
  landed, and only on the read's first request (the first page, a `for_each` item's first page, or a direct file
  download); a skip rule that matches a later request, or the first request of a resumed attempt, fails the read.
  Skipped `for_each` items are counted in the read's end notice together with `on_missing` skips. A skip rule without
  `body_contains` must name exact codes and none of 401, 403, 408 or 429. `skip` is refused with `export` and on
  datasets that are or could be incremental: a raw `cursor`, a `{{ watermark }}`/`{{ window_upper }}` reference, an
  `incremental:` block, or a `columns:` contract (its columns can be the cursor of a SQL-declared incremental, which the
  connector cannot see on a first run or under `--full-refresh`). At run time a skip rule that matches a read the engine sent a watermark (a cursor, value or upper bound) fails the read instead of skipping. Where no watermark reaches the connector (the first run, or `--full-refresh`, of a raw-mode SQL-declared incremental), the read reports the skip and the engine fails the node with PZ0540 (see the `ISkippedReadPartition` entry). **A skipped read lands an empty table: an output in
  `replace` mode fed only by it is emptied for that run.** The dataset's rules cover its own (item) requests;
  `for_each.on_status` covers the list request. Built-in cases still come first: a proxy `407` (which a rule cannot
  name), a `401` (or, for `session`, any `reauth_status` code) handled by a token sign-in (`azure_ad`,
  `oauth2_client_credentials`, `oauth2_refresh_token` or `session`), and a `410` on a replayed delta link; rules then
  come before `for_each.on_missing`. The connection key `retry_after: {header, kind}` (`kind`: `seconds`, `ms` or `epoch`) supplies
  the wait when a `429` or `503`, or a response a rule classifies as transient, has no usable `Retry-After`. It is capped
  at 600 seconds (a stated wait above a day adds a note to check `kind`), also applies to sink requests and to a
  `session` login answered `429` or `503`, and moves the shared pause of a concurrent read. A value that is not a
  number, or a wait that is already over (zero, or an epoch in the past), is ignored with a note, and the next source
  of a wait applies. Without these keys, behaviour is unchanged.
- **http: `stop_at_watermark` for newest-first feeds.** A dataset with `cursor_order: desc` and
  `stop_at_watermark: true` stops crawling at the first page that holds a record at or below the stored watermark;
  those records are dropped in the connector, the newer ones on that page land, and a notice gives the page and the
  dropped count. Records with a null cursor land on the pages read up to the stop page; null-cursor records on later
  pages are not read, and the stop notice says so with the count of those that landed. Without a watermark (first
  run, `--full-refresh`) the feed is read to the end. The option requires `cursor` (with `cursor_type` in raw mode,
  a `columns` name in contract mode), and it must name the incremental cursor: a different one fails before the
  first request, also on a resumed attempt. The feed must really be newest-first: within one attempt, a cursor value
  greater than the one before it fails the read; a retry that resumes mid-crawl checks from its resume page on. The
  option is refused with `for_each`, `file`, `delta_pointer`, `max_pages` and `pagination.concurrency` above 1, so
  the crawl always ends at the watermark or at the natural end of the feed. Checkpoints still resume the crawl page
  by page.
- **http: `for_each.values` and `for_each.dedupe`.** `for_each.values` is a literal list of maps used instead of a list
  request, for "the same endpoint per region / account / metric": each map's keys are the item fields (every entry
  must have the same keys; values are strings, numbers, booleans or null), and the item request, escaping, `pz_item`,
  `on_missing` and `concurrency` work as with a list request. Checkpoints fall after every item at concurrency 1; with
  `for_each.concurrency` N above 1 the values are read in pages of 4×N with a checkpoint at each page's barrier, so a
  retry re-reads at most one such page. Those checkpoints carry a hash of the whole `values` list; if the list was
  edited before the retry, the read starts again from the first value, with a notice. The list-request keys (`path`, `query`, `fields`, `pagination`, `max_items`,
  `on_status`, ...) are refused next to it. `for_each.dedupe: true` skips a list record whose fields tuple an earlier record of the
  same read already had (first occurrence wins; fields compare as JSON values, so `"1"` and `1` differ, and a missing
  field equals a null one), and reports the count and the first duplicate in a notice. Duplicates do not count toward
  `max_items`. Dedupe is per attempt: a retry resumed mid-list remembers only the records before its position on the
  resumed list page, so it may read again an item first seen on an earlier page. The set of seen items costs roughly
  30–60 bytes per distinct item and has no cap.
- **http: cursor tokens in headers.** `strategy: cursor` can read its next-page token from a response header with
  `header: <name>` instead of `pointer:` (exactly one of the two), and send it in a request header with
  `location: header`, where `param` is the request header name. Both combine with each other, with `location: body`
  on POST reads, and with the `for_each` list request. A missing or empty header ends the crawl; a header sent more
  than once is a permanent error. A token sent in a header must be visible ASCII with no whitespace at either end,
  otherwise the read fails without showing it. The page header counts in the repeated-request guard and is kept
  across redirects. Its name cannot be one pz or the HTTP stack owns (`Authorization`, `Proxy-Authorization`,
  `Cookie`, `Host`, `Connection`, `Transfer-Encoding`, `Expect`, `TE`, `Upgrade`), a header .NET treats as a content
  header (`Content-*`, `Expires`, `Last-Modified`, `Allow`), or one the connection's `headers:`, `api_key` auth or
  session `auth.inject.header` also sets; each of those three is reported by `pz validate` and refused when the read is
  planned, before any request.
  Checkpoints of a header-paged read use a new `v4:` token that stores the URL (without a session query token), the
  body and the page header only, never connection headers or credentials; every other read's tokens are unchanged.
  An unknown `location` is an error that names `query`, `body` and `header`, on GET and POST reads alike, so a typo
  never sends the position in the query string to an API that reads it elsewhere; `location: body` needs
  `method: post`.
  A session sign-in whose `auth.inject.query` names a query parameter that pagination sets (`param` or `size_param`
  of `page`, `offset` or a query `cursor`, on the dataset or its `for_each` list; names compared decoded, in any case)
  is reported by `pz validate` and refused when the read is planned, before any request: each would overwrite the
  other on every page. Every such clash of a dataset and its list is reported at once.
- **http: export job clean-up and multi-file results.** `export.cancel_path` (with `{job_id}` exactly once, and the
  engine bindings) and `export.cancel_method` (`delete` by default, or `post`, `put`, `patch` in any case; no body)
  cancel a job that never became ready: one that timed out, reported a `failed` status, failed a poll, or whose run was
  cancelled while it was still running. A job that reached its ready state is never cancelled, even when its download
  or file read fails later. The cancel is sent at most once per job, through the gate as non-idempotent (never retried),
  and waits at most 10 seconds (5 once the run is cancelled, by a node timeout or Ctrl-C, and never longer than
  `timeout_seconds`). Only its status is read. Its outcome is a notice, never an error: the read fails with its own
  error. A job whose start request failed has no id, so it cannot be cancelled (`export.idempotency_key_header`
  keeps the retried start on that job instead). An empty job id is a permanent error before any poll or cancel, and
  so is an id with a `/`-separated segment that is exactly `.` or `..`, a `\` or a control character, which a server
  or proxy decoding the escaped `/` would resolve to another resource.
  Slash-separated ids such as `projects/1/jobs/2`, and base64 ids with `//` or a leading or trailing `/`, still work,
  inserted escaped as one path segment as before. `download_pointer` may now resolve to a list of URLs: each file is downloaded and read in order, with the full single-file budgets
  (`max_download_mb`, the decompression cap, the idle timeout) and one scratch file on disk at a time. Every URL is
  checked (a string, a valid URL, `allow_hosts`) before the first download. A repeated URL is read once, with a notice
  that counts the duplicates. More than 1000 entries is a permanent error. An empty list reads as no rows, with a
  notice. A 404 on any file of several is an error. Under `if_missing: empty`, several files give one notice that
  counts the files with no matching member. There is still no checkpoint: a retry starts a new job. Without
  `cancel_path`, and with a single URL, nothing changes.
- **http: proxy, client certificates and a private CA.** Two optional connection keys. `proxy` is `none` or a map
  `{url, user, password, bypass}`; `url` must be an `http://` URL (the TLS connection to the target still runs end to
  end through the proxy), it supports basic auth only, and credentials go in `user`/`password` (a `url` with userinfo is
  refused). `tls.ca_file` adds trust anchors from a PEM file; the anchor may be an intermediate CA. The system roots
  stay trusted, and expiry and hostname checks always apply. There is no switch that disables validation.
  `tls.client_certificate` is PKCS#12 (`.pfx`/`.p12`) or PEM plus `key_path`. It is presented to `base_url`'s origin and
  to the `allow_hosts` hosts the connection's own client reaches (for example a next-page link), the same way connection
  headers travel; it is not presented by the bare client (credential-free file downloads from other hosts) or to an
  OAuth2 token endpoint on another origin. Both settings apply to dataset, sink, check and OAuth2 token requests. For
  `auth.type: azure_ad`, `service_principal` uses them, `managed_identity` ignores them, and `credential_chain` combined
  with `proxy` or `tls` is refused. Failures are explicit: a TLS trust failure is permanent and names `tls.ca_file`; a
  proxy `407` is permanent and names `proxy.user`/`proxy.password`; a dropped connection while a client certificate is
  configured is a transient error with a `tls.client_certificate` hint.
- **http: parallel fetching.** Two opt-in keys, each an integer 1-16 (default 1, which behaves exactly as before).
  `pagination.concurrency` reads up to N pages at once; it needs `strategy: page`, applies only to datasets without
  `for_each`, and cannot be combined with `delta_pointer`. Pages still land in order. `for_each.concurrency` runs up
  to N items of one list page at once, with a barrier before the next list page; rows from different items
  interleave. Checkpoints are taken only at list-page barriers, so a retry re-fetches the current list page's items.
  A list page whose items yield no rows gets no checkpoint of its own. When concurrency is above 1, a `429` or `503`
  response with `Retry-After` pauses every request of that read until that time, capped at 600 seconds (with
  concurrency 1 there is no shared pause). Set `rate_limit:` on the connection when using concurrency. File items
  use one scratch directory per worker, so disk use can reach N times the size of one download.
- **http: read with POST.** `method: post` on a dataset sends a request body, so APIs that take their query in the
  body work: Elasticsearch/OpenSearch `_search`, GraphQL, and report endpoints. `body` is a map (sent as JSON, or as a
  form with `body_format: form`) or a string. A string body has its bindings expanded and is sent with `content_type`
  (default `application/json`; set e.g. `application/graphql`); GraphQL APIs usually want the map form
  `{ query, variables }`. String values in the body expand the same engine bindings as `query:`. A binding that is
  null on the first run becomes JSON `null` in the body; use `initial:` to avoid it. `pagination.location: body`
  writes the page number, offset or cursor into the body instead of the URL (`param` and `size_param` are JSON
  pointers, for example `/from` and `/size`; `size` with `location: body` requires `size_param`), and a crawl
  resumes from a checkpoint at the right page. A GraphQL error returned with HTTP 200 fails the read when
  `error_pointer` points at the response's `errors`. A `307` or `308` redirect keeps POST and the body; `301`, `302`
  and `303` switch to GET without a body. A POST read cannot be combined with `delta_pointer`. Elasticsearch
  `search_after` is not supported, so `from`/`size` paging cannot page past Elasticsearch's default 10,000-hit window
  (the request fails). Point a `read:` only at endpoints with no side effects: a retry or a resume sends the request
  again.
- **http: two more pagination strategies.** `next_url` follows a next-page link in the response body
  (`pointer: /@odata.nextLink` for Microsoft Graph/OData, `/links/next`, `/next`); a relative link resolves against the
  current request, and every link is still checked against the connection's allowed hosts. `offset` pages with
  `offset`/`limit` (rename with `param`/`size_param`, start with `start`) and advances by the rows each page actually
  returned, so an API that serves fewer than `size` rows cannot make the crawl skip any. Both work with checkpointed
  resume; `offset` also takes `stop_on_short_page`.
- **http: sign in with OAuth2.** Two new `auth` types. `azure_ad` signs in to Microsoft Entra ID (Azure AD) as a service
  principal (`client_secret` or `certificate_path`), a managed identity, or the default Azure credential chain
  (`credential_chain`, which includes `az login`). Its `scope` must be the API's `<resource>/.default`
  (for example `https://graph.microsoft.com/.default`); `pz validate` warns about any other form, a malformed
  `tenant_id` is refused at validation, and a scope Entra refuses fails with a hint naming it. `certificate_path` is
  resolved against the project directory and also accepts `~/` for the home directory. The generic
  `oauth2_client_credentials` works with any token endpoint (`token_url`, `client_id`, `client_secret`, optional
  `scope`). Both cache the access token and refresh it up to five minutes before
  it expires (half the lifetime for short-lived tokens). `timeout_seconds` bounds each sign-in request (the Azure CLI
  step of `credential_chain` has its own timeout), and retries are left to the engine. A `401` on a token the API had
  never accepted fails permanently with a hint to check `scope`; a `401` on a token it had accepted drops the token and
  is retried by the engine, which signs in again. A sign-in failure is reported without the secret or token. A
  refused client (`oauth2_client_credentials`: `invalid_client` or `unauthorized_client`; an `azure_ad` service
  principal: those or AADSTS7000215, 7000222, 700016, 90002, 700027, 7000112, a wrong, expired or unknown secret,
  certificate, application or tenant) is tried once per connection per run: the other nodes fail at once with the
  same error and send nothing, and the next run, also in a long-lived `pz mcp` server, tries again. A clock-skewed
  assertion (AADSTS700024) and throttling are not latched, and neither are `managed_identity` and `credential_chain`,
  whose failures are about the machine and send no secret an identity provider could count against an account.
  `pz validate` warns when `certificate_path` points inside the project directory, where it is easily committed.
  `http` now joins the connectors anchored on the project directory.
- **http: read files, zip archives and export jobs.** A dataset with a `file:` block reads the response as a file
  instead of a JSON page: `format` is `csv`, `tsv`, `json` (`layout: lines` for NDJSON, or `document` with `items`) or
  `xml` (`records: /a/b/c`, DTDs prohibited). `archive: auto` (default) sniffs a zip or gzip from the first bytes; a
  zip needs `members`, a glob such as `sessions_*.csv`, so one daily zip becomes several tables (several datasets can
  read different members of the same archive, each with its own format and columns). `if_missing: empty` reads zero
  rows when no member matches, and emits a notice naming the dataset and glob. The default `error` lists the entries.
  `file_column` adds the member path as a column; raw mode (no `columns:`) lands an exact envelope with `payload`,
  `pz_file`, `pz_row` and `pz_fetched_at` (plus the cursor column when the dataset declares one). CSV takes
  `delimiter` (TSV fixes it to tab and rejects it); CSV and TSV take `header` and `skip_lines`; `encoding`
  (`utf-8`, `utf-16`, `iso-8859-1`) applies to every format.
  Files stream through a temp file that is always deleted; `max_download_mb` on the connection (default 4096) caps the
  download, and decompressed bytes are capped at 20 times that, so a zip bomb fails instead of filling the disk. A
  `200` response with an error-page content type (an HTML login page, or a JSON error for a non-JSON format) is refused
  instead of landed as rows. An `export:` block covers asynchronous exports: the dataset's request (often a `method:
  post`) starts the job, `status_path` is polled until `status_pointer` reaches a `ready` value (or fails on a `failed`
  one, quoting `message_pointer`), then the file is downloaded from `download_pointer` or `download_path`. Polling defaults to every 10 seconds
  (`poll_interval_seconds`) and gives up after 30 minutes (`timeout_minutes`). The start
  request is never retried by the gate, but a failed start (a `5xx`, a dropped connection) or a timeout is transient,
  and the engine's node retry then begins a new job, unless `export.idempotency_key_header` lets the API recognise
  the retry. Only a job whose id pz knew is cancelled, and only with
  `export.cancel_path`. A pre-signed download URL on another host must be in `allow_hosts` and is fetched without
  credentials. `{job_id}` and the engine bindings expand inside `status_path` and `download_path`. File datasets take
  no checkpoint, `pagination`, `delta_pointer` or `max_pages`. In file mode, a redirect or download to another host
  carries no credentials and no connection headers, and its query is hidden in messages.
- **http: dated URLs.** `path` now expands bindings like `query` and `body`, each value escaped as one path segment
  (a null binding in `path` is an error that names the fix). The new `{{ run_date }}` binding is the day of the run
  shifted by whole days, configured by `run_date: { offset_days: -1, timezone: Europe/Bucharest, format: yyyy-MM-dd }`
  (defaults 0, UTC, `yyyy-MM-dd`), and taken from the run's start, so start, polls, download and every retried
  attempt of the run agree across midnight. For
  a file with a date column, a windowed dataset catches up a missed day per run: `sync: { mode: incremental, cursor:
  day, initial: "2026-10-01", max_window: 1d }` with `path: /exports/daily/{{ window_upper }}.zip`. The window's upper
  bound can reach today, whose file may not be published yet: that download fails (404) and nothing is lost, the
  watermark stays and a later run fetches the day. Use `until:` or schedule the run after the vendor publishes.
- **http: one request per list record (`for_each`).** For APIs that expose child data only per parent
  (`/orders/{id}/lines`), `for_each:` describes a list request, and the dataset's own `path`, `query`, `body`,
  `pagination`, `items` and `file:` describe the item request sent once per list record. The list request takes the
  usual request keys (`path`, `query`, `method`, `body`, `body_format`, `content_type`, `items`, `pagination`,
  `error_pointer`, `max_pages`, and `on_status`), so it can page, POST and use `{{ watermark }}`, `{{ window_upper }}` and
  `{{ run_date }}` (`run_date:` stays at dataset level and is shared). `fields` maps a name to a JSON pointer into
  each list record, and `{{ item.<name> }}` uses it in the item request's `path`, `query` and `body`. In a string
  `body:` whose content type is JSON (`application/json`, the default, or any `+json`), an item reference is refused
  at validation, since a value spliced into JSON text could change its structure: write the body as a map, where the
  reference is a typed JSON value. Each item crawl pages to its last page before the next item starts, and in file
  mode the item request is a download, so "list the exports, then download each one" works. A value from the API is
  escaped by position (a path segment, a query value, a typed JSON value, or form-encoded text), is never expanded
  again, and a path segment that item values turn into `.`, `..` or nothing is refused. Numbers are sent with their
  JSON text, and a referenced field that is missing, null, an object or an array fails the read, naming the list page,
  the record and the field.
  In contract mode a `columns:` entry named like a field is filled from the item. In raw mode a `pz_item` column (a
  JSON object of every declared field, a field missing from the record as null) follows the envelope columns, and the
  cursor may be an item field in either mode. `for_each.on_missing: skip` moves on after a 404 or 410 on an item's
  first request (a 404 on a later page still fails) and reports the count in a notice at the end of the read; the
  default `error` fails. `for_each.max_items` stops after that many list records, with a notice, and does not fetch a
  further list page once it is reached. An item-level `max_pages` that stops items before their last page is reported
  in one notice at the end of the read. Like `for_each.max_items`, that notice counts per attempt. On an incremental dataset (a declared watermark, a raw `cursor:`, or a
  `{{ watermark }}`/`{{ window_upper }}` reference in either request) `for_each.max_items`, `for_each.max_pages` and
  the item-level `max_pages` are refused at validation, because an item cut short would be skipped for good once the
  watermark passes it; the 50,000-page ceiling stays an error everywhere. A read resumes from a checkpoint at the item
  and page it reached. The list page is fetched again, and if the record the checkpoint was taken at is no longer
  where it was (the list shifted), the list page is read again from its first record rather than mislabelling items or
  skipping records at the old index: duplicates are possible, and a merge sink removes them. Skips are carried in the
  checkpoint, so they are reported across retries; `max_items` counts per attempt. A file-mode item checkpoints only
  between items. `for_each` cannot be combined with `delta_pointer` or `export:`. Datasets without `for_each` are
  unchanged.

### Changed

- **`pz validate` runs the plan's offline connector probes on builtin connections.** It opens each connection, resolves
  each dataset's read shape and probes the native scan or copy, as `pz plan` does. A config `pz plan` would refuse now
  fails validation too: a gcs source without `auth: hmac`, an unknown postgres `ssl_mode`, a three-part duckdb output
  entity, an `on_status` `skip` on an incremental http dataset. A native-path refusal that depends on what is on disk
  (a database file not written yet) stays the plan's. Process-hosted connectors are not probed.
- **A connector that fails while the plan probes it exits 3, not 2.** A refusal coded `config` is PZ0301 and exits 2.
  Any other connector failure while planning, transient or not, is PZ0330 "connector '<x>' failed while planning"
  and exits 3 (fatal), as does a connector process that broke protocol or died (PZ0357, PZ0358). A connector that
  would not spawn or handshake (PZ0355, PZ0356) exits 2, as it does when the registry is built. A refused connection
  is one error naming the connection, however many datasets and outputs use it. None of these is PZ0500 any more.
- **A JSON number in a contract `timestamp` column has a clearer error.** It used to be "value is not a valid
  timestamp". The http connector now says it is a JSON number and names `epoch_unit`; sftp's JSON reader says it
  "does not read epoch numbers as timestamps".
- **JSON pointers follow RFC 6901 array indexes.** In http's `items`, `cursor_pointer`, pagination and `for_each`
  pointers, an array index with a leading zero, a sign or blanks (`/data/01`, `/data/+1`) no longer selects an
  element; it resolves to nothing, as the RFC says. `/data/0` and `/data/1` are unchanged.
- **http: responses are requested compressed.** Reads, writes and the connection check send
  `Accept-Encoding: gzip, deflate, br` and unpack what comes back; JSON pages typically shrink to 10–20% on the wire
  (measured: a 1 MB page 54% faster, a GitHub issues page 35% faster). `max_response_mb` caps the unpacked size.
  Servers that ignore the header send plain responses as before. No new option.

### Fixed

- **http: an `api_key` sent as a query parameter is no longer stored in checkpoints.** An API that echoed
  `?api_key=...` into its next-page links had the key saved in the run's checkpoint tokens. Every secret query
  parameter of the connection's auth (`api_key` with `param:`, a session `inject.query` token) is now removed from a
  URL before any checkpoint is encoded, matched by decoded name in any case (`API_KEY`, `%61pi_key`), and the current
  value is added back to the resumed request. Error messages mask such an echo the same way, where they used to
  match the exact name right after `?` or `&` only: the name now matches in any case and encoding, and also when the
  API echoes the URL HTML-escaped (`&amp;api_key=`), JSON-escaped (`\u0026api_key=`) or percent-encoded inside
  another parameter (`next=...%3Fapi_key%3D...`).
- **http: an `api_key` query parameter named like a pagination parameter is refused.** The key and the page position
  overwrote each other on every request. `pz validate` reports it and the plan refuses it, with the other pagination
  clashes.
- **http: an `api_key` (or session query token) echoed in another letter case is no longer sent twice.** A next link
  carrying `API_KEY=...` kept that pair beside the one the sign-in added; the echo is now replaced.
- **mcp: the literal-credential guard (PZ0601) checks nested options and entity options, by whole name segments.** It
  looked only at a connection's top-level strings, by substring, so a literal secret under an http `auth:` block,
  `proxy:`, `tls:` or `headers:` was written to `connections.yml`, `pz_add_entity`/`pz_set_entity_options` checked
  nothing, and names that merely contained "key" or "pass" were flagged. A key is now split into segments (`_`, `-`,
  `.`, camelCase) and is secret-bearing when a segment is a secret word (password, pass, pwd, secret, token,
  credential, authorization, cookie, apikey, sig, connection string) or a `key` that is not a column (`primary_key`,
  merge `keys` are not), unless its last segment says where or what a thing is (`_url`, `_pointer`, `_path`, `_file`,
  `_header`, `_type`, ...): proxy `bypass` and `idempotency_key_header` pass. Inside `headers:`, auth and session
  headers (`X-Auth`) count; a user-name header (`X-Auth-User`) and `Idempotency-Key` do not. The keys of `columns:`,
  `column_pointers:` and `for_each.fields` are data names and are never matched. Under a secret-bearing key a number
  is refused, and a string is refused when it holds a literal secret: `${...}` references and pz bindings
  (`{{ watermark }}`) with structure around them (`Bearer ${TOKEN}`, `theme=dark; session=${S}`,
  `${USER}:${PASSWORD}`) are accepted. A connection-string setting (`password=hunter2` in a DuckLake libpq catalog,
  `AccountKey=...`) is checked in any value. Request `body` strings (login or dataset, form or JSON) are read field by field, and any URL-shaped
  value is checked for a typed `user:password@` or a literal secret query parameter (`path: /r?api_key=...`, an
  Azure SAS `sig=`). Errors name the dotted path (`auth.login.body.password`, `entities.orders.read.query.api_key`).
- **A `${VAR}` inside a YAML flow map gets a quoting hint.** `auth: { token: ${X} }` failed with a bare PZ0101
  "Malformed YAML" (the `{` of the reference opens another map). When the failing lines hold a `${` written unquoted
  inside a `{ }` or `[ ]` collection, the hint now says to quote it, `token: "${X}"`, or to use block style, also
  when the parser fails without a line number.
- **A connector's config refusal during `pz plan`/`pz run` is no longer PZ0500 "a bug in pz".** An http dataset the
  connector refuses (`on_status` `skip` on an incremental dataset, `stop_at_watermark` without a cursor,
  `for_each.values` with `max_items`, `watermark_time_zone` without `watermark_format`, `for_each` caps on an
  incremental dataset) was not reported by `pz validate` and failed the plan with exit 3. `pz validate` now reports
  each one as PZ0301 naming the dataset and option, every dataset at once, and the plan refuses it the same way.
- **`pz validate` checks the outputs of connections that also read.** Only write-only connections' `write:` options
  were checked against the connector's output schema; an http, localfiles, s3 or duckdb output's typo went unreported.
- **MCP `pz_plan` resolves relative connection paths against the project.** It anchored the project only after
  compiling, so the planner opened connections with paths resolved against the server's working directory (a
  relative http `tls.ca_file`, a sqlite or duckdb `path`). It now anchors before compiling, as `pz plan` does.
- **An unusable credential or TLS file is a config error.** A missing or unreadable http `tls.ca_file` or
  `tls.client_certificate`, azure_ad `certificate_path`, gcs `key_file`/`key_json` or sftp `private_key_path` is PZ0301
  (exit 2), naming the setting.
- **http: a PKCS#12 client certificate's key stays in memory on Linux.** It used to be imported with the default key
  storage. Windows keeps it, because SChannel presents only a persisted key, and the key lives only as long as the
  connection. macOS keeps it too, because it cannot import an ephemeral key.
- **A wrongly-typed connector option is a config error.** `ConnectorConfig.GetInt`/`GetBool` and postgres's
  `ssl_mode` threw raw .NET exceptions (PZ0500) on a value of the wrong kind; they now refuse it as config.
- **http: nanosecond watermarks are cut, not rounded.** A stored value with more than 7 fractional digits used to be
  rounded to the 100 ns tick, which could carry into the next second and skip that second's rows; the extra digits
  are now dropped.
- **http: an `allow_hosts` entry no longer receives credentials over plain http.** A next-page link or redirect to
  `http://<allowed host>` from an `https://` `base_url` sent the connection's token unencrypted; it is now refused.
  An `http://` `base_url` may still reach allowed hosts over http. `pz validate` now warns when an `auth:` block or an
  `Authorization` header is sent to an `http://` `base_url` (loopback excepted).

### Security

- **Build with .NET SDK 10.0.403 (runtime 10.0.14).** `global.json` now requires it, so the Native AOT compiler resolves
  to `Microsoft.DotNet.ILCompiler` 10.0.14, which fixes the Brotli decoder out-of-bounds write (CVE-2026-111497,
  GHSA-p3jp-9v83-76w9); with 10.0.400 the NuGet audit failed the build. The Rust workspace takes `pulldown-cmark`
  0.13.6 (RUSTSEC-2026-0433, quadratic parsing; a build-time dependency).

## [0.17.0] - 2026-11-01

### Added

- **Mark sensitive columns with `redact: true`.** On a source `columns:` entry, with the long form
  `email: { type: varchar, redact: true }` (in `connections.yml` or at the `source()` call site), and in a pipeline
  sidecar's new `columns:` list (`- name: contact` / `redact: true`), which only marks and enforces nothing. Marks do
  not follow a column through a pipeline; mark it again on the step. `pz preview` shows a marked column's values as
  `•••`. Adding or removing a mark changes no node id. `pz validate` warns (PZ0403) when a sidecar marks a column
  the pipeline does not output.
- **`pz preview <node>` shows a sample of a source or pipeline.** `--run <id>` / `--run-dir <path>` read a finished
  run's `staging.duckdb` read-only; the run directory alone suffices, because `pz run`/`pz retry` now record each
  node's relation and redaction marks in it (runs from an older pz report PZ0537). `--limit` 1-500 (default 50);
  `--json` prints one JSON object. Columns marked `redact: true` show `•••`; long values are cut at 200 characters.
  A view is previewable from a run; a sink, a check or an ephemeral pipeline is not (PZ0538). New codes: PZ0537
  (nothing to preview from this run), PZ0538 (not previewable), PZ0539 (invalid options). `--fresh` compiles the
  current project and runs the node and its ancestors in a throwaway in-memory DuckDB, reading at most `--slice` rows
  per source (default 1000, 1-100000), so joins and totals may look thin; it never runs a sink or a check and never
  reads or writes state (`--state-url`/`PZ_STATE_URL` are ignored), and a cdc dataset is read as a snapshot. An
  ephemeral pipeline can be previewed fresh. Connectors now receive the slice as `ReadHints.Limit`; pz stops reading
  after it either way.

## [0.16.2] - 2026-10-30

### Fixed

- **A failed node's next step is shown.** Several node failures carried their remedy in a field no output reads:
  the console, `run_results.json`, the NDJSON stream and MCP show only a node error's code and message. So
  "run 'pz schema accept'" on schema drift, "run 'pz restore'", the circuit breaker's "retry with 'pz retry' after
  the cool-down", the node timeout's `engine.node_timeout`, the windowed watermark type mismatch's
  `--full-refresh`, and the sink merge and upsert guidance never reached anyone. pz now appends that next step to
  the message as a `pz:` line, like its other failure guidance.

## [0.16.1] - 2026-10-30

### Fixed

- **A watermark whose cursor type does not fit the column fails with the fix, not a bare conversion error.** A
  watermark set with the wrong `pz state set --type` (say `date` on an integer `id`) failed the next plain
  incremental run with `PZ0501` and DuckDB's `Could not convert string '***' to INT64`, naming neither the watermark
  nor the remedy. pz now checks the stored type against a `columns:` contract before reading, and against the
  column's landed type before trimming staging, and fails with `PZ0505` naming the key, both types and the commands
  that fix it (`pz state clear`, then `pz state set` with the column's type). `int` and `bigint` read each other's
  values and pass. When a database connector applies the watermark inside the read and the read fails, and the
  watermark was set by hand, the `PZ0501` message now ends with a note naming it.

## [0.16.0] - 2026-10-29

### Breaking

- **An incremental read from a file source passes only rows after the watermark.** A plain incremental dataset
  (`sync: {mode: incremental, cursor: …}` with no `max_window`) relied on the connector to apply `cursor >
  watermark`, which is optional, and the file and object-store connectors (`localfiles`, `s3`, `azureblob`, `gcs`,
  `sftp`) do not. Every run therefore sent the whole source downstream: an `append` output received every row again
  on each run, and pipelines over it recomputed over all rows. pz now removes the rows at or below the stored
  watermark from staging after landing, on every path, as it already did inside a `max_window` window. Database
  connectors already filtered, and SQL-declared incrementals (`watermark()` in a pipeline) filter in their own SQL,
  so neither changes. A file-sourced incremental run now moves only the new rows: reported row counts drop, an
  `append` output stops receiving the backlog, and an aggregate over the source covers the new rows only.
  *Migration:* nothing to edit for the usual intent (load what is new). A pipeline that relied on seeing the whole
  file every run, such as a running total recomputed from scratch, should read the file without `sync:`, or run
  with `--full-refresh` whenever it needs the full source.

## [0.15.0] - 2026-10-29

### Added

- **`pz state set` creates a missing watermark.** It used to edit existing entries only, so a fresh clone could not
  be given a starting point: the first run always extracted in full. Pass the cursor column and its type with the
  value: `pz state set erp.orders --value 2026-07-01 --cursor updated_at --type timestamp`. Without both, a missing
  key is still refused (PZ0513), now naming the two flags. On an existing entry `--cursor` and `--type` are optional
  and must match what is stored (PZ0516 otherwise); a set never changes them. This is how a platform run's window can
  be replayed on a laptop.

### Fixed

- **The linux-x64 pz starts on Ubuntu 24.04, Debian 12 and older again.** 0.13.0 and 0.14.0 were packed on
  `ubuntu-latest` after GitHub moved it to Ubuntu 26.04, so their Native AOT binary needed glibc 2.43 and
  failed with ``version `GLIBC_2.43' not found`` everywhere older (most container base images, Azure
  Container Apps, CI runners). Linux packages now build on a pinned `ubuntu-24.04`, and the release fails
  before anything is pushed if any Linux binary needs a glibc newer than 2.39
  (`scripts/check-glibc-baseline.sh`). linux-arm64 was already pinned and was not affected.

## [0.14.0] - 2026-10-28

### Added

- **Opt-in ambient cloud identity for external connectors.** pz starts every connector process with a
  cleared environment, so a connector using a cloud SDK's managed identity, workload identity, IRSA, ECS task
  role or GCP federation could not find it (only the VM metadata service and credential files under `HOME`
  worked). A connector now declares the clouds it needs with `<PzAmbientIdentity>azure;aws</PzAmbientIdentity>`
  (groups `aws`, `azure`, `gcp`); the SDK writes `"ambientIdentity"` into `pz.connector.json`, and pz forwards
  that cloud's identity variables (such as `IDENTITY_ENDPOINT` and `IDENTITY_HEADER` on Azure Container Apps),
  plus its region and project settings, to that package only. `azure` also forwards a service principal
  configured through the environment (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID` with `AZURE_CLIENT_SECRET` or
  `AZURE_CLIENT_CERTIFICATE_PATH`), so that setup works for the connector as it does for builtin ones. Other
  variables holding a static secret, such as `AWS_SECRET_ACCESS_KEY`, are never forwarded; a
  `GOOGLE_APPLICATION_CREDENTIALS` that names a service-account key file is, so a `gcp` package can use that key. `pz restore` prints
  `receives host identity: <groups>` under every package that declares any. A manifest without the field is
  written byte-for-byte as before and keeps the same environment; an unknown group fails the pack
  (`PZSDK006`), is ignored with one warning when pz loads a hand-written manifest, and an older pz ignores the
  field. The Rust SDK does not write the field yet: add `"ambientIdentity"` to its manifest by hand.

## [0.13.0] - 2026-10-27

### Added

- **`--log-sql` on `pz run` and `pz retry`** publishes a `node_sql` event with the exact statement each
  pipeline node and `custom_sql` check hands DuckDB, after templating and watermark substitution, once per
  attempt and before it runs. Capped at 65,536 characters (`truncated` and `chars` say when it was cut). Off by
  default: `env()` can inline a secret into SQL, so a consumer that turns it on must mask what it shows. It needs
  `--log-format json` (otherwise the run is refused with exit 2) and is written to stdout NDJSON only: never
  persisted to `pz.run_events` under `state.events: true`, and not counted as a dropped event there.

## [0.12.0] - 2026-10-26

### Added

- **`IProjectingNativeScan`**, for connector authors whose native scan can read only the requested columns.
- **`extensions:` in `project.yml`** lists DuckDB extensions, core or community (such as `jev`), that pipeline
  SQL calls. pz installs and loads them the way DuckDB does, before any SQL runs, in every session that runs or
  validates the project; an extension already in DuckDB's extensions folder is used without a download, which is
  how an offline machine works. A failure is reported for every listed extension as **PZ0402**, and an unknown
  function in a pipeline now hints at listing its extension. `run_results.json` records each loaded extension
  and the build DuckDB reports for it.

### Fixed

- **A whole-row reference is no longer pushed down as a column.** `jev(t, …)` passes the row `t`, which source
  pushdown read as a column named `t`; the read now fetches every column.

- **DECIMAL(38) values beyond `System.Decimal` are no longer silently corrupted.** Arrow's
  `Decimal128Array.GetValue` cannot hold a value with more than 28 significant digits (or a scale above 28) and
  drops digits without an error, so such values left DuckDB changed. Universal-tier egress, the CSV and NDJSON
  writers (and the NDJSON reader), the SqlServer sink, the Azure/GCS/SFTP partitioned writers, the SFTP
  incremental window filter and check result formatting now carry every digit. The Postgres sink cannot (Npgsql
  writes `numeric` only from `System.Decimal`), so a universal-tier write of such a value now fails, naming the
  column, instead of committing a wrong number; round or cast the column in the pipeline. Connector authors get
  `Decimal128Cells` in `Pz.Connectors.Abstractions.Batches` for exact reads, `ArrowBatchBuilder` accepts a
  `SqlDecimal` for a decimal column, and the TestKit sink suite gains a beyond-range decimal fact on the
  type-matrix hooks.

### Changed

- DuckDB calls wait for the session's connection asynchronously instead of blocking a thread-pool thread:
  callers queued behind a held connection no longer each occupy a pool thread (64 queued callers previously
  grew the pool by about 60 threads). Wall time is unchanged within noise on a 2-CPU run (32 callers x 50
  1,000-row appends).
- **A slow source no longer blocks other nodes' DuckDB work.** Channel-path ingest (Postgres, SqlServer, Sftp,
  Azure Blob and GCS reads, and LocalFiles under `force_universal`) held the session gate for the whole stream, so
  every other node's DuckDB work waited for the slowest source. It now holds the gate while waiting for a batch
  only while no other operation is waiting for it: the rows appended so far are committed and the gate handed
  over as soon as one is (and after at most 122,880 rows per hold). With a Postgres source streaming 400k rows
  over ~9 s next to an independent local 1M-row CSV group-by chain, that chain finished at ~9.25 s before (when
  the slow source starts first) and ~0.23 s after (alone: ~0.19 s). A slow sink still blocks other nodes' DuckDB
  work: a transaction holds the gate throughout, and an egress drain until all but its last buffered batches are
  read out. An uncontended ingest still commits once per 122,880 rows, so tiny batches cost what they did before:
  10,000 one-row batches into a file-backed staging database on an NVMe disk take ~53–60 ms either way, read
  directly or through the bounded channel a source load feeds.
- **Faster compile and egress.** Compile reuses one DuckDB parse session per command (a wide project with 200
  sources: 2250 to 284 ms). Universal egress concatenates DuckDB chunks by column (1M rows: 246 to 73 ms; mixed
  utf8/decimal/timestamp/date: 576 to 102 ms). `scripts/macro-bench.sh` times the built CLI instead of
  `dotnet run`, `scripts/scale-bench.sh` measures project-size scaling, and `PZ_BENCH_INPROCESS=1` switches the
  benchmarks to BenchmarkDotNet.
- **Egress concatenates straight into pooled native memory.** Universal egress writes each concatenated
  column directly into the pooled allocator instead of staging it on the managed heap. Managed allocation per
  1M-row egress drops from ~38.5 MB to ~1.1 MB (mixed types: ~63.7 to ~1.3 MB), and Gen2 collections from
  10,000 to 6,000 and from 17,000 to ~10,000 per 1k operations (BenchmarkDotNet, in-process).
- **Native scans stage only the columns and rows the pipeline reads.** A wide Parquet source
  (2M rows, 50 columns) read by `select id, c1 from … where k = 7` now stages 3 columns and 20,000 rows instead of
  50 columns and 2,000,000 rows (SourceLoad 19.8 s to 63 ms, min of 3). A native SourceLoad's `rows`
  (`run_results.json` and NDJSON) now counts the filtered staged rows, and `pz plan` reports pushdown for native
  scans. The dry compile runs in an in-memory database. The drift baseline re-seeds once on the first run after
  upgrading. Drift detection on native scans now covers the columns the pipeline reads, so an added column the
  pipeline never reads is no longer reported, as on the universal tier's pruning connectors.

## [0.11.3] - 2026-10-16

### Fixed

- **Iceberg `storage: azure` on Linux.** The iceberg connector loaded DuckDB's azure extension without choosing a
  transport, so on Linux every HTTPS request to Azure Storage failed with `Problem with the SSL CA cert` (the bug
  0.11.2 fixed for azureblob). It now sets `azure_transport_option_type = 'curl'` on Linux, as azureblob does.
- **Native IO errors keep the detail that explains them.** Redaction masked every quoted literal in a DuckDB error,
  so an Azure CA-bundle failure read as `could not open file: '***' ... Original error message: '***'`. Object/file
  URLs are now kept (userinfo and query string, e.g. a SAS token, masked) and an extension's nested
  `Original error message: '...'` is kept when it ends the line, with URLs, inner quoted literals and credential
  values (`key=value`, `key: value`, JSON pairs, `Bearer`/`Basic`/`SharedKey`) masked. Every other literal is
  still masked, and the echoed statement is still dropped.

## [0.11.2] - 2026-10-15

### Fixed

- **Azure Blob native reads and writes on Linux.** The DuckDB azure extension's default transport could not find
  the system CA bundle (seen on Ubuntu 24.04 and Arch), so every native scan and native copy failed before any
  request left the host, reported as `PZ0501 ... this could mean the credentials used were wrong`. The azureblob
  connector now sets `azure_transport_option_type = 'curl'` on Linux, which uses the system bundle. Managed
  identity (`auth: managed_identity` with `client_id`) now works natively on Azure Container Apps.

## [0.11.1] - 2026-10-14

### Security

- **Patched `System.Security.Cryptography.Pkcs`.** NuGet.Protocol and Microsoft.Data.SqlClient brought in 8.0.1 and
  9.0.4, flagged by CVE-2026-84008 and CVE-2026-70162 (GHSA-846f-f764-76mx, GHSA-2fmv-rv2c-59x7). `Pz.PackageManagement`,
  `Pz.State.SqlServer` and the SQL Server connector now pin 10.0.13.
- **Patched `rustls` in the Rust connector SDK lockfile.** 0.23.45 to 0.23.46, for RUSTSEC-2026-0346, -0347, -0348
  and -0349.

## [0.11.0] - 2026-10-13

### Added

- **Connector stats ABI.** A connector reports what its remote service did through `ConnectorStats.Current`
  (requests, wire bytes, remote time, throttles, one cost unit, up to eight namespaced extras) and declares
  `ConnectorCapabilities.ReportsStats`. Invalid values are dropped, never thrown. The TestKit gains opt-in
  `Reported_stats_are_valid` / `Reported_write_stats_are_valid` facts that skip without the capability.
- **`remote` on `node_completed` and `run_results.json`.** The stats a node's connector reported, omitted when there
  are none.
- **`pz.remote.*` span attributes and metrics** for the same figures.
- **C# connector SDK.** The `ctx.Remote` helper, an HTTP handler that records requests, wire bytes and 429/503 throttles, a
  200-span cap per operation, and redaction of spans from foreign `ActivitySource`s. The HTTP handler also counts
  the bytes of streamed (chunked) request and response bodies as they are sent and read. `RemoteCalls` has a public
  constructor taking an `ActivitySource`, so connector unit tests can build one.
- **Sink stats are snapshotted after the write session is disposed** (C# and Rust SDKs), so numbers a session reports
  while disposing are included in the commit response, as they already were for abort.
- Libraries built on Azure.Core emit their `ActivitySource` only when the AppContext switch
  `Azure.Experimental.EnableActivitySource` is set; set it before creating clients, then list the source in
  `PzConnectorHostOptions.ActivitySources`.
- **Rust connector SDK.** `pz_connector::stats()` and `pz_connector::remote::start`, for sinks.
- **`pz connector test` vector `commit-stats-valid`** for connectors declaring `ReportsStats`. It commits once more
  to the probe target.
- **PCP.** The `GetReadStats` RPC, and `stats` on the write-commit and abort responses.

### Changed

- **Exported spans carry error codes and types only.** A failed node span's status description is its error code
  (for example `PZ0501`), its `exception` event carries `exception.type` and `pz.error.code` with no
  `exception.message`, and the `retry_scheduled` span event drops `reason` for `exception.type` and `pz.error.code`,
  because a connector's message can echo data values. Full messages remain in `run_results.json`, the NDJSON events
  and console output.

### Notes

- Attributes from libraries listed in `ActivitySources` and `Meters` fail closed: only a fixed set of safe keys
  (system, operation, database and collection names, server address and port, status codes) is exported, and every
  other attribute is dropped. A span is dropped, not exported, when it records an exception or any event attribute
  other than `exception.type`, or has a link carrying attributes: events and links cannot be edited, and exception
  messages can carry data values. Its status description is cleared. Children of a dropped span export with a parent
  id pointing at it. A foreign span's name is replaced by its source name plus the operation name, if recorded (at most
  96 characters), a span with any event not named `exception` is dropped, and only the exact `Pz.Connector` source and
  meter are treated as the SDK's own (`Pz.Connector.*` is filtered like any library). An invalid OTLP endpoint is
  reported on stderr by scheme, host and port only.
- A commit or abort that fails reports no stats for that call.
- A partition read abandoned early (cancellation, or a failure elsewhere) reports no stats for that stream.
- Rust SDK stats cover sinks only; the Rust SDK has no source support.
- Requests a hosted connector makes during open, plan and schema calls are not counted.
- The Rust SDK does not redact foreign `tracing` spans.
- Rust `stats()` reaches only code awaited inside the SDK's call, not work moved to `tokio::spawn`.

## [0.10.0] - 2026-10-12

### Added

- **Node facts on every completed node.** `node_completed` and `run_results.json`'s `nodes[]` carry `connector`,
  `connection`, `strategy` (`native_scan`, `native_copy` or `arrow` — the tier that actually moved the data),
  `stages` (`extractMs`, `ingestMs`, `egressMs`, `writeMs`, each stage's own wall time in the last attempt, plus
  `extractStartMs`…`writeStartMs`, when it began counted from the node's start) and
  `attempts`. All optional; a node that carries none writes exactly what it wrote before.
- **Run phase timings.** `run_completed` carries `phases` (`loadMs`, `compileMs`, `validateMs`, `restoreCheckMs`,
  `planMs`, `executeMs`); the terminal `run_results.json` adds `finalizeMs`.
- **Richer OpenTelemetry.** Node spans carry the node facts plus rows, ops, stall timings, provenance, caught-up,
  partition, delivery and CDC counts; failed nodes get an error status with a sanitized one-line description and an
  `exception` event; retries are `retry_scheduled` span events whose reason is sanitized to one line. The `run` span
  is back-dated to the run's first phase, has a `phase.<name>` child per phase, carries status and node counts, ends
  in error when a run fails or stops early (naming the phase: "run ended during <phase>" / "run ended after
  <phase>"), and records `breaker.state_changed` events. Failing `pcp.*` RPC spans in both connector SDKs carry an
  error status, `rpc.grpc.status_code` and `error.type` (the gRPC code name), never the message. Never on a span: SQL
  text, connection config, watermark values, sync tokens or CDC positions.

## [0.9.3] - 2026-10-10

### Added

- **`pz run --until-caught-up [--max-runs N]`.** Repeats the run while any windowed source with a stop (`until`,
  `until: now`, or a SQL ceiling) reports `caughtUp: false`, so a backfill in slices no longer needs a shell loop.
  Each pass is a full run that writes its sinks and advances the watermark before the next starts. The loop stops when
  every such source has caught up (exit 0), when a run fails (that run's exit code), on a stop signal (exit 3), or
  after `--max-runs` passes (default 100; exit 0 — the next invocation continues from the stored watermarks). With no
  windowed source that has a stop, it runs once. A final `note: until-caught-up: …` line gives the pass count and why
  it stopped (stderr under `--log-format json`). `--full-refresh` applies to the first pass only.

## [0.9.2] - 2026-10-09

### Fixed

- **`--full-refresh` resets the watermark on the HTTP and SQL Server state backends.** A full refresh skipped reading the
  stored watermark (and a feed's or CDC source's sync state), so a versioned store saw its advancement as a write by
  another run and refused it: the run printed `PZ0527 … PZ0520` and kept the old value, and the next run went on from
  there instead of from `initial`. The run now reads the entry and ignores it, so its own advancement replaces it. The
  local file store was not affected.

## [0.9.1] - 2026-10-09

### Added

- **OTLP over HTTP.** `pz run`, `pz test` and `pz retry` take `--otel-protocol http/protobuf` with
  `--otel-traces-endpoint` and `--otel-metrics-endpoint` (full URLs, used as-is; either alone is fine), so a run can
  export straight to a backend that only takes OTLP/HTTP, such as Azure Monitor. Bodies are gzipped and span batches
  are capped at 256 so a request stays under 1 MB. Metrics over HTTP are delta, with base-2 exponential histograms.
- **`--otel-headers-file`.** Header lines (`Name=value`) re-read before every export, so the caller can refresh a
  token while the run is going. A missing or malformed file sends without it and prints one `note:`; the content is
  never printed.
- **`pz.run.id` on every metric point**, so one run's metrics can be filtered where resource attributes are dropped.
- Connectors receive the HTTP settings through `HostInfo` (`otel_protocol`, `otel_traces_endpoint`,
  `otel_metrics_endpoint`, `otel_headers_file`); both SDKs export over HTTP. Connectors built on an older SDK export
  nothing under `http/protobuf` (gRPC is unchanged).

### Changed

- **`--otel-*` flags win over `PZ_OTEL_*` variables as a set.** When any `--otel-*` flag is given, every `PZ_OTEL_*`
  variable is ignored, so a stray variable on the host cannot turn an explicit flag set into a usage error. With no
  flag, the variables apply as before.
- pz no longer follows ambient `OTEL_EXPORTER_OTLP_PROTOCOL` or endpoint variables: every exporter option comes from
  its flag or `PZ_OTEL_*` variable. `OTEL_EXPORTER_OTLP_HEADERS` is still honoured.
- The Rust connector SDK adds the OTLP/HTTP transport (reqwest's blocking client with rustls and aws-lc-rs, the
  provider rustls defaults to, so a connector's own rustls code is unaffected), which adds about 7 MB to a release
  connector binary.

## [0.9.0] - 2026-10-09

### Added

- **`pz run`, `pz test` and `pz retry` join a caller's trace.** With telemetry on, a W3C `TRACEPARENT` (and
  `TRACESTATE`) in the environment makes the `run` span a child in that trace, so an orchestrator can link a run
  to its trace before it starts. The caller's sampling decision is honored: an unsampled parent (flags `00`) means
  pz exports no spans for that run, while metrics still flow. An invalid value is ignored with a `note:` line.
- **`caughtUp` on `node_completed` and in `run_results.json`.** A windowed source with `until` (or a SQL-declared
  ceiling) now says whether it has caught up, so a platform or a shell loop can repeat `pz run` until every
  backfill is done instead of reading the `note:` line or comparing watermarks.
- **`until: now`.** A windowed dataset with a date or timestamp cursor can stop at the time the run started (UTC)
  instead of a fixed value, so a scheduled job keeps the source current one window at a time. The last window stops
  just before the run's start: a date cursor loads up to yesterday (UTC), never half of today. The cursor must hold UTC
  values: an empty window moves the watermark to its end, so a cursor in a local time behind UTC would skip rows.

## [0.8.0] - 2026-10-08

### Added

- **`pz cdc status` and `pz cdc drop` take `--state-url` and `--log-format json`.** A platform can run them
  against the state store its runs use and read `cdc_status` / `cdc_dropped` NDJSON events.

### Fixed

- **`pz cdc drop` accepts a schema-qualified entity** (`erp.dbo.orders`). The target splits on its first dot,
  so a SQL Server cdc dataset `pz cdc status` reports can also be dropped.

## [0.7.0] - 2026-09-30

### Breaking

- **Quoted YAML scalars stay strings** (`password: "0123456"` no longer becomes `123456`).
  *Migration:* unquote pz's own numeric/boolean keys (`threads: "4"` is now PZ0120).
- **Unquoted `${VAR}` is typed by its value** (`port: ${PGPORT}` is an integer; `$${` is a literal `${`).
  *Migration:* quote references feeding text options, e.g. `password: "${PGPASSWORD}"`.
- **Unknown `write:`/`sink()` options on builtin sinks are refused (PZ0301).**
  *Migration:* remove or fix the named option; it never had an effect.
- **Pipeline file stems and connection names must be plain identifiers**, and names differing only by
  case collide (PZ0110, PZ0230).
  *Migration:* rename offending files, connections or datasets.
- **A relative path escaping a declared `root:` is refused (PZ0365).**
  *Migration:* use an absolute `path:` or move `root:` up.
- **`pz restore` honours `pz.lock.json`** (exact versions, sha512-verified) instead of re-resolving.
  *Migration:* use `pz restore --update` to pick up `project.yml` changes.
- **SinkWrite node ids include `keys:`/`duplicates:`/`on_delete:`.**
  *Migration:* none; a `pz retry` of a pre-upgrade run re-runs its sinks.
- **`Pz.Connectors.Abstractions` drops `Microsoft.Extensions.Logging.Abstractions`.**
  *Migration:* connectors not built on `Pz.Connectors.Sdk` that use `ILogger` add the reference.

### Added

- `pz runs`: list prior runs (`--json` supported, local or SQL Server state).
- `pz completion bash|zsh|fish|pwsh`.
- `engine.node_timeout`: bound one node attempt; exceeding it fails with PZ0525.
- `connector_log` run event: connector log output is no longer dropped.
- Connector SDK name/version on the PCP handshake, shown by `pz connectors`.
- `IOutputConfigSchema`: sinks can publish a schema for their write options.
- Iceberg `storage_scope:` option.
- `connect_timeout_seconds`/`command_timeout_seconds` for sqlserver, postgres (and sftp connect);
  `state.timeout_seconds` for the HTTP state backend.
- Rust connector SDK builds and runs on Windows.
- Windows: connectors are killed with pz (Job Object); socket directory is owner-only.
- Lock records a per-file sha512 and the RID; tampered installs are PZ0326, a wrong platform PZ0321.
- TestKit: more sink acceptance facts and a `ColumnPruning` fact (existing subclasses unaffected).
- Each release publishes a GitHub Release with a standalone `pz-win-x64.zip` (the winget source).
- Release: changelog-entry check and packaging proofs gate the publish; SHA-pinned actions,
  `global.json`, dependabot, `cargo audit`, build provenance.

### Changed

- Rust SDK moves to tonic 0.14 and opentelemetry 0.32.
- Unquoted decimal connector versions (`version: 1.10`) are refused; quote them.

### Fixed

- **Wrong rows/columns:** predicate pushdown across outer joins, column pruning with joins, and
  positional native `append` (now `by name`) for SQLite, MySQL, DuckDB, DuckLake, MotherDuck,
  Quack and Iceberg.
- Parquet writes (managed path) no longer truncate timestamps to milliseconds.
- External connectors start on Windows; a chatty connector (stdout) no longer hangs the run;
  connector processes end when their node is done.
- Rust-SDK sinks could hang at commit.
- Transient errors mid-stream are retried; connector error codes/hints and exit signals are reported.
- Integer connector options arrive as integers over PCP; unknown capability bits no longer fail the
  handshake; Arrow shape guards compare types structurally.
- Ctrl-C and node timeouts interrupt running DuckDB statements; SIGTERM/SIGHUP shut down cleanly.
- Overlapping runs no longer lose watermarks or fail writing `.pz` artifacts.
- Watermark advancement continues past a failing dataset.
- Compile reports every broken pipeline, accepts a trailing `;`, and handles comments/`WITH RECURSIVE`
  in ephemeral inlining.
- New refusals and warnings: duplicate checks (PZ0113), mixed `watermark()` cursors (PZ0231),
  `run_id` in SQL (PZ0232), bad `schema_policy`, unknown keys in `engine:`/`retry:`/`rate_limit:`,
  `${VAR}` inside entity blocks, conflicting MotherDuck tokens, unpinned SFTP host keys (PZ0364).
- Huge integer/decimal kwargs no longer crash compile.
- Unhandled exceptions are PZ0500 (exit 3); usage errors exit 2; disk-full/permission errors have
  their own codes (PZ0531, PZ0532).
- `pz restore` works offline when the cache is complete and repairs torn installs.
- SQL Server/HTTP state: correct transient classification, no O(N²) artifact writes, no hang on a
  dead event store, safe concurrent schema migration.
- Culture-independent run ids and YAML value rendering.
- Relative `private_key_path` (sftp) and `key_file` (gcs) resolve against the project.
- HTTP connector: `max_response_mb` capped, non-object records refused, redaction no longer throws.
- `pz mcp`: JSONC config files, `file://` docs mirrors, schema for undeclared entities,
  `pz_run` reports its own run.
- DuckDB "could not connect to server" is transient; ducklake accepts an empty sqlite catalog.
- Connectors SDK: pooled allocation on the write path, no hang on a dead reverse channel.
- Rust SDK parity fixes (abort semantics and others).

## [0.6.1] - 2026-09-10

### Changed

- Every published NuGet package now carries the pz icon.

### Fixed

- Out-of-process connectors: a read with a column-pruning hint that is not a
  leading prefix of the declared schema no longer crashes `pz run`. The
  Connectors SDK opened the data-plane stream with the declared (unpruned)
  schema, so pruned batches were decoded by position into the wrong columns
  and handed to DuckDB as garbage. The SDK now opens the stream with the
  declared schema narrowed to the hint, refuses a batch shaped differently
  from the stream, and the engine refuses a batch shaped differently from
  the staging table before DuckDB sees it. Connectors built on
  `Pz.Connectors.Sdk` 0.6.0 or earlier must be rebuilt on the fixed SDK to
  pick up the stream fix; the engine-side guard turns the crash into a node
  failure for connectors that have not been. Until a connector is rebuilt, a
  pruning read that previously happened to produce correct rows (a hint that
  is a leading prefix of the declared schema) now fails the node cleanly as
  well: with this release and an un-rebuilt pruning connector, every pruned
  read fails until that connector ships on the fixed SDK.

## [0.6.0] - 2026-09-08

### Added

- Out-of-process connector telemetry: `HostInfo` carries the run id and OTLP
  endpoint, and PCP injects W3C trace context into the connector handshake, so
  a connector process's own OpenTelemetry spans and meters nest under the
  engine's node span. Both connector SDKs build their OTel providers from
  `HostInfo`, parent `pcp.<Rpc>` server spans and data-plane stream spans on the
  host's traceparent, bound telemetry flush at shutdown to the aggregate flush
  bound, and restore the ambient activity after a root span. The Rust SDK
  additionally exports tracing spans and meters to the host's OTLP endpoint,
  and `pz-connector` exposes a composable tracing layer with span attributes
  aligned to the C# SDK.
- Hosted connector instances are named after the connection (`pz.instance`),
  and the engine opens the run span around every phase, not just execute.

### Fixed

- Rust SDK: a pre-installed subscriber is reported instead of silently
  exporting nothing; a flush that misses its bound says so, and exporter
  warnings surface on stderr; the write-stream span drops noisy code/thread
  attributes.
- Connectors SDK: a header-less RPC now roots its own span and reports an
  unusable endpoint instead of failing silently.

## [0.5.2] - 2026-09-07

### Fixed

- Connectors SDK: `PzPackaging=aot` fails loudly at restore time when the
  restored package never saw `PublishAot` (PZSDK005), instead of silently
  falling back to a CoreCLR-hosted package that PZ0360 then refuses.

## [0.5.1] - 2026-09-07

### Fixed

- Connectors SDK: a project-level `PzPackaging` MSBuild property is honored
  instead of being overridden; `pz connector test`'s config now interpolates
  environment variables.

Everything below ships in the first public release.

### The tool

- `pz` as a self-contained .NET global tool: `init`, `compile`, `plan`, `validate
  [--connect]`, `restore`, `run`, `test`, `retry`, `ls`, `connectors`, `cdc`,
  `clean`, `state`, `schema`, `mcp`. Exit codes 0/1/2/3; `--log-format json`
  emits the documented NDJSON event stream (https://pipelinez.dev/events/).
- dbt-shaped authoring: one `connections.yml` (connections → entities), SQL
  pipelines with `ref()`/`source()`/`sink()` templating, checks as first-class
  nodes, a compiled and inspectable DAG under `.pz/target`.
- DuckDB as the engine: sources stage into a per-run DuckDB database, SQL runs
  in-process, sinks drain out over zero-copy Arrow; two data-plane tiers (native
  scan/copy and the universal Arrow path) chosen per node by the planner.
- Incremental EL: SQL-declared watermarks, bounded backfill windows, commit-gated
  advancement, per-instance retries and circuit breakers, `pz retry` with staged
  data reuse and carried-forward sinks, CDC from Postgres (pgoutput) and SQL
  Server (change tables) with `pz cdc status`/`drop`.
- Correctness guardrails: schema-drift detection (`on_source_drift`), duplicate
  merge-key warnings (PZ0522), lossy integer-inference warnings (PZ0523),
  ambiguous date-order warnings (PZ0524), memory budgeting with disclosed limits.
- Eight first-party connectors: local files (csv/NDJSON/parquet), Postgres,
  SQL Server, MySQL, SQLite, S3-compatible object storage (source and sink,
  with a documented Google Cloud Storage recipe via its S3 interoperability
  mode), Azure Blob Storage, HTTP APIs. Object-store format parity: parquet,
  csv, and NDJSON json on local files, S3, and Azure Blob alike, in both
  directions.
  Third-party connectors ship as ordinary NuGet packages against the versioned
  ABI in `Pz.Connectors.Abstractions`, with `Pz.Connectors.TestKit` as the
  acceptance suite.
- `pz mcp`: a Model Context Protocol server exposing typed introspect/verify/
  author tools (execution gated behind `--allow-run`), with credential and
  path-containment guards for agent-driven use.
- State that can leave the machine: SQL Server- and HTTP-backed state stores for
  ephemeral hosts; local deterministic JSON artifacts otherwise.
