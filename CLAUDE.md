# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

PipelineZ (`pz`) is a lightweight, developer-first batch data pipeline engine for SQL-based
ETL/ELT, powered by DuckDB, that can run anywhere without requiring a data platform. A project
is one
`connections.yml` (places with credentials) + SQL files (transformations, and the reads and writes
they perform); `pz` compiles them into a dependency-ordered DAG and executes it in-process, moving
data through zero-copy Arrow via a versioned connector ABI. Pre-release (v0.x).

**The authoring surface.** There are no `sources/`/`sinks/` directories — one `connections.yml`,
where a **connection** is a place with credentials, an **entity** is a thing in that place named the
way that place names it (no `schema:`/`table:` — PZ0348), and the **direction** is the function you
call. `outputs:` is retired (PZ0347); leftovers are PZ0346.

- **Two surfaces, one declaration.** Every read and write option may be declared under
  `entities: <e>: read:`/`write:` **or** as a `source()`/`sink()` keyword argument — never both
  (**PZ0341**), never merged. There is no effective-config assembly; that is what keeps two surfaces
  from becoming a precedence problem. Kwarg names equal YAML keys at every nesting level, so moving
  an option is cut-and-paste.
- **`source()`/`sink()` are `IScriptCustomFunction`s** (`Pz.Core/Templating/`), not imported
  delegates — Scriban otherwise binds an unrecognized named argument into the next free *positional*
  slot. Named arguments are readable only off `((ScriptFunctionCall)callerContext).Arguments`. A call
  cannot span lines.
- **A source dataset is read by exactly one pipeline (PZ0349)**, which is what lets a pipeline's own
  SQL be the whole story for its reads.
- **SQL-declared incrementals need no `columns:` contract**:
  `where cursor > {{ watermark(s, e) }}` is the declaration, typed from the stored watermark. The
  bounded-window trio (`initial`/`max_window`/`until`) still needs a contract — bounds must be
  computable before the first extraction (PZ0213) — and ceilings are recognized (PZ0351).
- **Intent is documentation, never execution.** `description`, `owner`, a `columns:` list of
  `{ name, description, pii }` (sidecar or entity; an entry without `type` documents, a `type` there never
  contracts) and project `docs: { title, intro }` are excluded from every NodeId, so an edit invalidates no retry
  reuse and no watermark; with none declared every artifact is byte-identical. `pii: true` hides a column from AI
  actors only (`ActorKind.Ai`: MCP `pz_preview` masks it, `pz_staging_query` refuses the run, PZ0612); `redact: true`
  stays absolute. `pz docs` (`PzHost.RenderDocs`, pure over the `Manifest`) writes a byte-stable markdown catalog.

- **Data facts are always-on run facts (0.31.0).** Every Check node writes `observed` (`CheckMetrics` is the one
  metric/unit/bound table, shared with the analysis manifest's `check`) and a SinkWrite with an event-time column
  writes `dataAsOf` (`KindDispatchingExecutor.DataAsOfAsync`, `EventTimeProbe`; the column is resolved once at
  compile time by `DagCompiler.ResolveEventTimes`: declared `event_time: true` intent, else the pipeline's freshness
  column, else the one upstream cursor). A value read from a cell is withheld when `CheckSampleMask` says its column
  is marked or hidden (never selected, not masked after), a watermark of a marked cursor is written as
  `value: null, withheld: marked` with the raw value only in the run's `pz_meta.watermark_candidates`, and facts
  never fail a node. `masked: true` tells px to apply the AI counts-only rule. Contract: docs/events.md "Data facts".

- **Profiles are opt-in run facts.** `profile: true|basic|full|{...}` (entity `read:`, `source()` kwarg or pipeline sidecar, never
  two surfaces: PZ0341) or `project.yml` `profile: { default: basic|full }` makes `KindDispatchingExecutor` profile a
  succeeded SourceLoad/table Pipeline's staged table (`Pz.Engine/Profiling`: one aggregate for `basic`, `SUMMARIZE` plus a
  grouped top-values statement for `full`), bounded by a timeout/column cap/row cap and never able to fail a node. The result
  is the node's optional `profile` in `run_results.json` plus a `profile_computed` event; cell values (min, max, median,
  frequent values) are withheld for `redact: true` columns. Not part of any NodeId; with no opt-in nothing changes.
  `pz profile` / `pz_profile` (`--allow-data`) read it back.
- **`ReadHints`**: projection and predicate pushdown extracted from pipeline SQL by DuckDB's own
  parser and passed to capable connectors; part of the SourceLoad content hash.
- **`root:`** on `localfiles`/`s3` says where the place is; `path:` is optional (a read with none is
  `<root>/<entity>.<format>`, a write `<root>/<entity>/`).
- Samples are points on that spectrum (`mssql-mart` declares its whole read in SQL). Templates are not: every
  template declares its options in `connections.yml`, the layout `pz fmt` keeps, and
  `TemplateCatalogTests.Every_template_passes_fmt_check` gates it, because a fresh scaffold must pass `pz fmt --check`.

## Build & test

Requires the .NET 11 SDK. Docker is optional — suites needing Postgres/MinIO (Testcontainers) use
`Xunit.SkippableFact` and SKIP cleanly without it (`tests/Pz.TestSupport/DockerFacts.cs`).

```bash
dotnet build Pz.slnx -c Release            # zero warnings required (TreatWarningsAsErrors)
dotnet test Pz.slnx -c Release --no-build  # zero failures required (skips OK without docker)

# Single project / single test
dotnet test tests/Pz.Core.Tests -c Release
dotnet test tests/Pz.Engine.Tests -c Release --filter "FullyQualifiedName~Watermark"

# Packaging end-to-end proof (pack → tool install → pz init → pz run, offline; installs the
# host-RID Native AOT sub-package). Also a PR CI gate (ci.yml's pack-and-verify job); still worth
# running locally after touching src/Pz.Cli, templates/, or any packable .csproj.
scripts/verify-tool-install.sh

# Library package proof (pack Pz.Contracts + Pz.Host into a local feed, assert the nuspec dependency set
# equals the carried projects' PackageReferences and that no carried assembly or native file is a package
# dependency/asset, then build and run tests/fixtures/HostConsumer against the packages alone: analyze,
# compile, plan, run templates/sample, read run_results.json through Pz.Contracts). Also a PR CI gate
# (ci.yml's pack-and-verify job). Run after touching a carried project's PackageReference or Pz.Host/Pz.Contracts csproj.
scripts/verify-host-package.sh

# Native AOT runtime proof (publish native image → init/run/restore/PZ0360/PCP-spawn/MCP/serve over HTTP/LSP).
# Also a PR CI gate (ci.yml's verify-aot job). Linux only.
scripts/verify-aot.sh

# Connector packaging proof (publish AOT, then self-contained, through Pz.Connectors.Sdk's
# targets → pack → restore from a local feed → run both directions → `pz connector test`).
# Also a PR CI gate (ci.yml's verify-aot job, alongside verify-aot.sh). Linux only.
scripts/verify-sdk-package.sh
```

`PZ_TESTS_OFFLINE=1` skips network-dependent tests. Tests that download a DuckDB extension carry
`[Trait("Category", "DuckDbExtension")]`, skip offline, and run in CI's `format-extensions` job.
Benchmarks live in `tests/Pz.Benchmarks` (BenchmarkDotNet) plus `scripts/macro-bench.sh` (throughput) and `scripts/scale-bench.sh` (project-size scaling).

No direct pushes to `main` — land changes through a PR; CI (`.github/workflows/ci.yml`) must be
green. Seven jobs: `build-test`, an ubuntu+windows matrix where both legs build and run the full
`dotnet test` (with `PZ_TESTS_OFFLINE=1` and `--blame-hang-timeout 10m`) — `PZ_TESTS_OFFLINE` skips the
live-network tests and the docker suites that load DuckDB extensions from the network; on windows the docker suites
skip, because `DockerFacts` counts a daemon that can't run Linux containers as no docker, and everything
else runs for real, including the PCP host over AF_UNIX (only facts needing bash fixtures, `/proc` or
a unix exec bit skip there); `network-suites` (ubuntu), which runs those extension-loading docker suites (MinIO/S3,
GCS, Iceberg, Azurite, MySQL, DuckLake, Quack, SQLite) online against their containers, where `CI` makes a refused
image pull fail rather than skip; `pack-and-verify` (ubuntu), which runs `scripts/verify-tool-install.sh`
so the install path a stranger's first five commands depend on cannot silently rot, and `scripts/verify-host-package.sh`, the proof that the `Pz.Host`/`Pz.Contracts` packages restore and run for a consumer; `format-extensions`
(ubuntu), which runs the `Category=DuckDbExtension` tests (xlsx/avro, needing network to install
DuckDB's excel/avro extensions) that `build-test` excludes; `verify-aot` (ubuntu), the Native AOT
runtime proof, followed in the same job by `scripts/verify-sdk-package.sh` (the connector packaging
proof, since both need the Native AOT toolchain); `azure-tls` (ubuntu), which serves Azurite over HTTPS
with a throwaway certificate in the system trust store and runs the `Category=AzuriteTls` tests, the only
CI coverage of the DuckDB azure extension's transport (plain-http Azurite never exercises it); and `rust` (ubuntu+windows), the Rust workspace's own
clippy/test plus the conformance script on both (fmt and cargo-audit on ubuntu only; the SDK's AF_UNIX
transport has a Windows half in `rust/pz-connector/src/transport.rs`). `release.yml` stays tag-triggered.

## Architecture

**The documentation lives at `https://pipelinez.dev`, not in this repository** — concepts (the
authoritative design description, kept drift-free against the code), how-to guides, the CLI and
`project.yml` reference, the NDJSON event contract at `/events/`, and memory/benchmarks at
`/performance/`. It is maintained in the `pz-site` repository. A change here that makes one of those
pages wrong needs a matching PR there.

Two files stay in this repo because the build and the test suite read them off disk:
`docs/events.md` (pinned by `EventsDocReflectionTests`, which asserts every `RunEvent` property is
documented there) and `docs/reference/authoring-for-agents.md` (embedded into the binary). Edit those
here — they are the source of truth, and the site's copies are generated from them. See
`docs/README.md`.

**Hub-and-spoke with DuckDB as the hub.** Sources land data into a disk-backed DuckDB staging DB
(`.pz/runs/<id>/staging.duckdb`), SQL pipelines transform inside DuckDB, sinks drain results out.
DuckDB is the buffer manager — the .NET side only ever holds in-flight Arrow batches.

**Layering (strictly downward):**

| Project | Responsibility |
|---|---|
| `src/Pz.Cli` | verbs, console rendering, exit codes (0 ok, 1 node failures, 2 config/validation, 3 fatal); `Rendering/DiagnosticConsole` prints every error and warning compiler style (`file:line:col`, a one-line code frame with a caret, `= hint:`, the first fix) and keeps the one-line `error CODE: message (file:line), hint: ...` under `--log-format json`, where a machine reads stderr line by line (px does); `UsageErrors` gives every wrong command line PZ0618 and exit 2; `CliHelp` is the grouped root help (a test pins every verb in one group); `--env`/`--actor` are declared only on the verbs that evaluate policy (`PolicyArgs.AddTo`) |
| `src/Pz.Contracts` | the wire shapes every consumer reads (diagnostic, MCP envelope, preview rows, run summary, `RunResults`/`RunNodeResult`, `Manifest`, `RunEventLine`, `ConnectorListing`, `StateView`, `ExplainEntry`) with one hand-written byte-stable writer per shape and one source-generated reader context (`PzContractsJsonContext`; no reflection, `[JsonExtensionData]` keeps keys a newer writer added); the embedded JSON Schemas (`schemas/*.schema.json`, `ContractSchemas.Get`, `$id` `https://pipelinez.dev/schemas/<name>/v1.json`); BCL only, no project references; the base of the published surface: **published as the `Pz.Contracts` package** (no dependencies, its own README, schemas embedded). `Pz.Contracts.Tests` and `RunResultsContractParityTests` (Engine) pin `Write(Read(bytes)) == bytes` against the engine's own writer, so a change to `RunResultsWriter` must change the Contracts writer too |
| `src/Pz.Core` | project model, YAML/SQL parsing, Scriban templating, DAG compilation, validation; `Fmt/` is `pz fmt`'s pure half: `HouseKeyOrder` tables, `KeyOrderFormatter` (whole-line moves of mapping entries over the original text, canonical-tree check that only key order changed), `KwargMover` (constant `source()`/`sink()` options into `entities: <e>: read:/write:`, refusals reported), `UnifiedDiff`; `CompiledDag.CallSites`/`CallKwarg.Literal` are what it reads |
| `src/Pz.Engine` | dispatcher, node executors, retries, run artifacts, watermark state (`Pz.Engine/State`) |
| `src/Pz.Host` | the composition root the CLI and MCP share: `HostResult<T>.Errors` is Contracts `Diagnostic` (ranges, fingerprint, fixes; `DiagnosticMapper` converts from the core `PzError`/`PzWarning`, `DiagnosticText` is the one-line console text), `FixApplier` applies a fix's range edits to all files or none; `PzHost.Open` -> `ProjectSession` owns project open/compile/validate/plan (`Compile`, `ValidateAsync`, `PlanAsync`, `WriteManifest`/`WritePlan`), `PzHost.OpenRegistryAsync` owns connector-registry construction (builtins + restored PCP hosts), `StateStores` state-backend resolution; `ProjectSession.RunAsync` owns the whole run composition for `pz run`, `pz retry`, `pz test` (`RunMode.Test`: checks only, read-only), `pz run --sandbox` (`RunMode.Sandbox`: sinks redirected to a DuckDB file under `.pz/sandbox/<id>/` by a pure DAG transform plus a `SinkWriteExecutor` guard, sources capped by `SourceSliceRows`, state read-only, cdc as a snapshot, own run root and retention, and a `ChangeReport` written next to its `run_results.json`; all of it chosen by `RunPolicy`) and the MCP `pz_run`/`pz_retry` (dry-compile, selection, run directory + `RunDirLock`, state stores, DuckSession, registry lease, plan, event bus/pump/renderer drain, retention, watermark/sync advancement, terminal snapshot -- the finalisation order is load-bearing and moved verbatim; `RunOutcome.RunWarnings` carries the run-time drift/merge/inference warnings); `ProjectSession.PlanRetryAsync` plans a retry (prior-run guards, changed-node notices as data) and `PzHost.FindLiveRunDir` is the live-run probe; `PzHost.LineageAsync` (column lineage of a node or column over the bound analysis); `PzHost.RunMetadataAsync` builds a finished run's `metadata.json` (`RunMetadataJson` in Contracts, schema `run_metadata`: per-node bound schema, profile, lineage and intent from run_results + an analysis, the analysis diagnostics, a sandbox run's change report; never a cell of data; `pz metadata`); `PzHost.Fmt` plans `pz fmt` (key order + kwarg moves as one edit per file in the fix shape; guarded by a scratch-copy compile that must give the same manifest and a second pass with no edits, else PZ0615 and nothing written) and `ApplyFmt` writes it through `FixApplier`; `PzHost.PreviewFreshAsync`/`PreviewRunAsync`/`QueryStagingAsync`/`ListRuns`/`Explain`/`ListConnectorsAsync`/`RestoreAsync`/`Scaffold` (+ `TemplateCatalog`, the embedded `templates/**`) are the read-only and setup operations both front ends call, `OpenReadyState` the state seams for a tool that has no run; `PzHost.RenderDocs`/`DocsAsync` render the `pz docs` markdown catalog (and its coverage check) from a `Manifest`, `LineageGraph.PiiClosure` (Contracts) marks `inheritedPii`; `PzHost.Analyze`/`AnalyzeAsync` compile a project to a `Manifest` without running or connecting (`EnvPolicy.Permissive` resolves every `${NAME}`/`env()` to a `pzvar_NAME` placeholder and reports the names; fixed run id and render time so node ids are stable; connection `settings` list only options the builtin connector schema declares and does not mark `writeOnly`, URL userinfo and secret query parameters stripped, a connector with no schema gets a fixed location-key allow-list; `ManifestNode.Options` (an entity's read/write options) follows the same schema-driven fail-closed rule at every nesting level and `ManifestBuilder.Options` is the only writer of it; `AnalyzeOptions.BindSchemas` (via `AnalyzeAsync`, `SqlDryCompiler.RunAsync(bindSchemas: true)`) fills `OutputSchema`, `PartialOnCompileError` returns a partial manifest on a compile error; none of the v2 members are written to `.pz/target/manifest.json` (golden-pinned); `PzHost.RestoreFromLockAsync` restores a committed lock with the PZ0327 sha512 check; `ConnectorSecretAnnotationTests` fails a builtin schema property that looks like a credential and is neither `writeOnly` nor reviewed); `Pz.Host.Policy` is the one policy evaluator (`PolicyEvaluator` over a `PolicyScope` that `PolicyScopes.Resolve` picks from `policy.yml`, `--env`/`PZ_ENV` and the actor; verdicts Allow/NeedsApproval/Deny, codes PZ0620-PZ0629; `EffectCalculator` derives the hashable `ChangeEffectItem`s from the compiled DAG and is the only writer of a sandbox report's `hash_inputs` and of `PlanReport.Effects`; `PlanGate` runs inside `RunExecutor` before any registry, DuckDB session or source read, `ApprovalStore` holds what `pz approve` recorded, and `StatePolicy` gates state ops; `PlanReport` carries `Effects`/`EffectsHash`/`PolicyDecisions`); `RunRequest.ApprovedPlan` is the gate's input; `ProtectedPaths` (Core) makes compile refuse any location inside `.pz` (PZ0629); results are `HostResult<T>` (errors + ordered `HostMessage`s, also delivered live through `OpenOptions.OnMessage`); references the builtin connectors; **published as the `Pz.Host` package**, experimental: every public type is `[Experimental("PZHOST001")]` (Host, Cli, Mcp and the test projects suppress it via `NoWarn`; the compiler reports it for same-assembly use too), and the package carries Core, Engine, DuckDb, Diagnostics, PackageManagement, Protocol, State.* and the builtin connectors as private assemblies in `lib/net11.0/` (`PrivateAssets="all"` ProjectReferences + the `_PzPackCarriedAssemblies` target) with their third-party packages declared in `PzHost.Dependencies.props` (`verify-host-package.sh` fails on drift), while `Pz.Contracts`, `Pz.Connectors.Abstractions` and `Pz.Connectors.Toolkit` are real package dependencies; because carried projects no longer flow transitively, a project that asserts on their types references them directly (`Pz.Host.Tests`); the public surface of Host and Contracts is pinned by `PublicApiSnapshotTests` against `tests/Pz.Host.Tests/ApiSnapshots/*.api.txt` (regenerate with `PZ_UPDATE_API_SNAPSHOTS=1`, commit the diff); never references Pz.Cli or Pz.Mcp; **writes nothing to the console** (advisories such as `--no-lock-check`, run-time notes and the run's summary lines are `HostMessage`s -- Advisory/Notice/Summary -- that the front end prints, live through `OnMessage`) |
| `src/Pz.DuckDb` | DuckDB interop (Arrow ingest/export, query, EXPLAIN) behind an interface |
| `src/Pz.PackageManagement` | in-proc NuGet resolution, `pz.lock.json`, the out-of-process connector host (PCP) |
| `src/Pz.Connectors.Abstractions` | **the connector ABI — the contract of the ecosystem**; may reference Apache.Arrow only |
| `src/Pz.Connectors.TestKit` | acceptance/contract test suite every connector runs against |
| `src/Pz.Connectors.Sdk` | the C# out-of-process connector SDK: serves any Abstractions connector over PCP (`PzConnectorHost.RunAsync`), prints its own manifest, ships the MSBuild packaging targets (Native AOT per RID by default) — published; the fixture `tests/fixtures/PcpFakeConnector` is built on it; exports the connector process's own OpenTelemetry (spans nested under the engine's node span via traceparent metadata, endpoint received in HostInfo) |
| `src/Pz.Diagnostics` | typed events, ActivitySource, meters; the event-renderer plumbing (`IEventRenderer`, `RendererPump`, `CompositeEventRenderer`) and the NDJSON `JsonRenderer` (over a `TextWriter`) over one event stream; terminal-shaped renderers (live tree, console) stay in Pz.Cli |
| `src/Pz.State.Http` | pluggable state backend: `IKeyedStateStore` over a server's run-scoped HTTP state endpoints (ETag/`If-Match` CAS), keyed state only — referenced directly by `Pz.Cli` |
| `src/Pz.State.SqlServer` | pluggable state backend: `IKeyedStateStore`/`IRunArtifactStore` over SQL Server, schema creation/migration, batched event persistence — referenced directly by `Pz.Cli`, not loaded as a connector |
| `src/Pz.Mcp` | the `pz mcp` verb's server (and `pz serve`'s, see below): 30 typed tools (introspect/verify/author/docs, `pz_apply_fix` among the authoring tools (range edits of a diagnostic's fix, all files or none, `Pz.Host.FixApplier`), `pz_runs`, `pz_explain`, `pz_lineage` and `pz_policy` (the agent's effective policy.yml rules) always registered, `pz_retry`/`pz_run_results` only under `--allow-run`, `pz_run` under `--allow-run` or `--allow-data` (a real run needs `--allow-run`; `sandbox: true` needs either; sample rows and `compare` need `--allow-data`), `pz_preview`/`pz_staging_query`/`pz_profile` only under `--allow-data`); every tool handler takes the `PzHost` directly (no seam class: `pz_run`/`pz_retry` run through `ProjectSession.PlanRetryAsync`/`RunAsync`, `pz_preview`/`pz_staging_query`/`pz_runs`/`pz_state`/`pz_init_project` through the host operations above) and keeps only MCP policy (PathGuard, the PZ0612 redacted-run refusal, hint rewriting); stdout carries only protocol frames because nothing the handlers reach writes the console (no `Console.Out` redirection) -- a run's NDJSON events, notes and summary, a scaffold's lines and advisories are said on stderr by name; referenced directly by `Pz.Cli`, not loaded as a connector **Structured content**: every tool also answers the envelope as `structuredContent` (`ArgumentValidatingTool` parses the unchanged text block, so `pz mcp` text is byte-identical) and advertises an `outputSchema` (`ToolOutputSchemas`: Contracts' `envelope` schema with `result` narrowed -- `pz_lineage` embeds the `lineage` schema, `pz_compile`/`pz_plan`/`pz_validate` list their stable keys); `StructuredContentTests` validates each tool's real structured content against it. **`pz serve`** (`Pz.Mcp/Serving`, `ServeCommand` in Pz.Cli): the same tool set as `pz mcp` as a long-lived server, `--stdio` or `--http [--listen 127.0.0.1:7433]` (streamable HTTP at `/mcp` via `ModelContextProtocol.AspNetCore` on Kestrel's slim builder, referenced only here); `ServeGuard` binds loopback by default, refuses a non-loopback listen without `PZ_SERVE_TOKEN`/`--token-file` (PZ0616), then requires `Authorization: Bearer` (constant-time) and checks `Origin` (loopback pages only on a loopback listener, else `--allow-origin`) and, on loopback, the `Host` header (PZ0617); no TLS in pz; the actor is `pz serve --actor` (agent by default); `SessionCache` keeps the opened `ProjectSession` and its compiled DAG warm per project directory, keyed by a content hash of every `*.yml`/`*.yaml`/`*.sql` and `pz.lock.json` re-checked on each call (no watcher), and only for calls with no `vars`; a run (`pz_run`/`pz_retry`) opens its own session, so crash isolation and the one-connection rule are `pz mcp`'s, and reports `notifications/progress` (a start and one per finished node) when the client sent a progress token; gates (`--allow-run`, `--allow-data`, policy.yml) are unchanged; `verify-aot.sh` proves the HTTP path on the native image |
| `src/Pz.Lsp` | the `pz lsp` verb's server: LSP 3.17 over stdio, hand-written (`Content-Length` framing, a request/notification dispatch, `System.Text.Json.Nodes`, no new dependency); references Pz.Host and Pz.Contracts, never Pz.Cli; stdout carries only protocol frames (nothing the handlers reach writes the console; the server's own log goes to stderr or `--log`); diagnostics from `PzHost.AnalyzeAsync` (permissive env, dry-bind) on open/save with Contracts ranges converted 1-based to LSP's 0-based (both count UTF-16 code units), quick fixes translated from `fixes[]` into `WorkspaceEdit`s (omitted for a buffer edited since the analysis), hover (a pipeline's compiled SQL via `PzHost.PipelineSql`, connector option docs from the published JSON Schemas), completion for `ref()`/`source()`/`sink()` names and `connections.yml` keys; analysis reads saved files (no buffer overlay) — referenced directly by `Pz.Cli`, not loaded as a connector |
| `connectors/` | first-party connectors: LocalFiles, Postgres, S3, SqlServer, AzureBlob, Gcs, Http, MySql, Sqlite, Sftp, DuckDb, DuckLake, Quack, MotherDuck, Iceberg |

`templates/` holds real, in-place-runnable projects that are simultaneously the browsable examples
and `pz init`'s only source, bound to `TemplateCatalog` by set-equality tests.

> `src/Pz.Mcp/Pz.Mcp.csproj` embeds `docs/reference/authoring-for-agents.md` so `pz mcp init` can copy
> it onto disk with no network and no source tree. It is the only documentation file still in this
> repository; moving or renaming it breaks the build. Every other page is fetched from the site by
> `pz_docs_list`/`pz_docs_search`/`pz_docs_get`.

**Load-bearing decisions** (don't undo these casually — see `https://pipelinez.dev/concepts/architecture-overview/`'s
"Decision log" for the full log):

- **Two-tier data plane, chosen per edge by the planner**: native scan/copy (connector hands DuckDB a
  SQL fragment; data never enters .NET) preferred over the universal Arrow `RecordBatch` stream path.
- **Arrow `RecordBatch` is the one canonical in-memory format** — zero-copy across the DuckDB C Data
  Interface, pooled off-heap native buffers (Arrow's managed default would put every batch on the LOH,
  so final buffers come from a power-of-two pool over `NativeMemory` and are recycled on dispose).
  Batch handed to `WriteBatchAsync` is engine-owned until the call returns; ownership bugs are the
  worst bugs here, and the TestKit enforces the lifetime protocol.
- **External (non-builtin) connectors are hosted out of process only (PZ0360).** A restored package
  must declare `runtime: "process"` (PCP); `"dotnet"` or a missing manifest is refused at registry
  construction — the process host is the trust and crash boundary for third-party code, and builtins
  are the only in-process connectors. The collectible-ALC host is deleted, and the CLI ships
  **Native AOT**: hybrid RID-specific tool packaging (`pz.<rid>` AOT sub-packages for
  linux-x64/linux-arm64/win-x64/osx-arm64 + a CoreCLR `pz.any` fallback, pointer package `pz`).
  First-party code stays at zero trim/AOT warnings (analyzers error); the third-party
  assemblies whose internals warn (NuGet/Newtonsoft, SqlClient, DuckDB.NET, Sylvan, Parquet.Net,
  the Google stack) are runtime-proven by `scripts/verify-aot.sh` (a CI gate), which
  drives init/run/restore/PZ0360/PCP-spawn/MCP against the native image. External C# connectors are
  written against `Pz.Connectors.Sdk`, which serves the Abstractions ABI over PCP.
- **DAG edges come from `ref()`/`source()`/`sink()` template calls at render time** (sandboxed
  Scriban, whitelisted functions only), never from parsing SQL. DuckDB still validates rendered SQL
  via EXPLAIN/PREPARE (validation tier 4). One narrow exception covers *derivation*, not edges:
  where a recognized form is total-or-error, DuckDB's own parser (`json_serialize_sql`, behind
  `ISqlAstReader`) may read it — that is how `watermark()` comparisons, `ReadHints` and column lineage (`AnalyzeLineage`, analysis only: never a node-id input, opaque constructs reported with a reason and never guessed) are derived.
  Hand-rolled or regex SQL parsing remains forbidden.
- **One serialized DuckDB connection per run** gated by a `SemaphoreSlim` — a correctness fix (one
  `DuckDBConnection` is not safe for concurrent statement execution; concurrent dispatch raced on
  native pending-query state). Channel-path ingest keeps the gate (and one open appender) only while
  nothing else waits for it, and hands it over when something does, so a slow source (Postgres, SqlServer,
  Sftp, Azure Blob, GCS) no longer serializes the run. Every gate wait must go through `DuckSession`'s
  counted wait helpers, or it sits behind an idle ingest. Transactions hold the gate throughout, and an egress
  drain holds it until all but its last buffered batches are read out, so a slow multi-batch sink still does.
  The earlier "~free" measurement holds only for DuckDB-local work; it does not cover a slow external source
  or sink. The gate probe's concurrent/sequential ratio is 0.93–1.00 (the probe's slow leg is an egress
  query, which holds the gate throughout), and connection-per-operation measured 0.85–0.94 on the same
  DuckDB-local work, so a second connection buys nothing there. Concurrency comes from the topological
  dispatcher + bounded channels, not parallel connections.
- **Execution is always staged materialize-then-drain**, never statement-scoped DML — even for the
  inline `INSERT INTO {{ sink(...) }}` form, which the compiler strips.
- **Native setup statements run once per run** (`NativeSetupLedger` on `RunContext`, keyed by exact
  statement text; concurrent nodes await the one in-flight execution; a failed statement is forgotten so
  a retry re-issues it). MotherDuck accepts `set motherduck_token` only before its first attach, so the
  per-node repetition the earlier native connectors tolerated would fail every second motherduck node.
  Setup statements stay idempotent for retries; connections whose setup texts differ each run their own.
- **The plan gate binds an approval to the exact effects, and policy only narrows.** `policy.yml` (optional, strict, `Pz.Core.Policy`) selects rules by environment (`--env`/`PZ_ENV`/`default`) and actor (human on the CLI, always agent over MCP; advisory locally, enforced server-side by whatever picks them). `EffectsHasher` (Pz.Contracts) hashes the canonical effect items (`sha256:`, sorted ordinally, no row counts, timestamps, paths or SQL); a plan, a sandbox report and an approval all hash through it, so `ChangeEffectItem` may only hold content-addressed facts (a reflection test pins its members). A run recomputes the effects of its effective selection and compares them with `--approved-plan` (PZ0625) or satisfies a policy `approval` rule (PZ0623) *before* the run directory, DuckDB session or any connector exists, so a refusal touches nothing; there is no `--yes` bypass and sandbox runs never need approval. MCP flags remain the ceiling (policy never registers a tool a flag withheld). For the agent actor (always, over MCP) a matching `--approved-plan` is honoured only when a person recorded it with `pz approve` (`ApprovalStore`, `.pz/approvals/<hash>.json`, expiring, byte-stable; PZ0627; `pz approve` itself refuses the agent actor, PZ0628) -- an agent can compute the hash, so no MCP tool may write under `.pz` and `PathGuard` refuses connector paths into it; a human's `--approved-plan` needs no record. Locally that only stops an MCP-only agent from self-approving and stays advisory against anyone with a shell; px enforces server-side. Budgets are counted by `WriteBudget` while sinks write, never estimated.
- **Every command runs the same 8 phases** (`load → restore-check → compile → validate → plan →
  execute → finalize → report`); `compile`/`plan` stop early. Node kinds: SourceLoad, Pipeline, Check,
  SinkWrite. Nodes have stable content-addressed IDs — that's what makes `pz retry` and incremental
  watermarks coherent.
- **Watermarks**: `.pz/state/watermarks.json` via `Pz.Engine/State/WatermarkStore`; connectors AND
  `cursor > $wm` into extraction; new watermark = post-land `MAX(cursor)` against local staging,
  persisted only after every downstream SinkWrite commits (carried-forward sinks count, but only when
  their SourceLoads landed as `reused` — the advancement-time provenance gate in
  `WatermarkAdvancement`).
- **Retry reuse + delivery guarantees**: `pz retry` copies succeeded SourceLoads' staged tables from
  the failed run (per-node ATTACH alias; any guard failure falls back to re-extraction with a note)
  and seeds prior-committed sinks as carried-forward results; `run_results.json`/NDJSON carry additive
  `provenance`/`watermark` fields (omit-when-absent). The guarantee matrix is a stability contract
  (`https://pipelinez.dev/concepts/delivery-guarantees/`): merge/replace effectively-once, append at-least-once —
  incremental→append fails compile (PZ0214) without `write: { duplicates: accept }` on the output.

## Binding conventions

- xunit with **plain `Assert.*`** — no FluentAssertions or similar.
- **Conventional commits, one commit per green build/test cycle.**
- **Error philosophy**: every user-facing error carries a `PZ####` code and names the file/node,
  cause, and a next step. Validation reports **all** errors (aggregate, never fail-one-at-a-time). No
  silent failures. Exception taxonomy: `PzConfigException`, `PzValidationException`,
  `PzConnectorException` (`IsTransient`/`RetryAfter` drive engine retries — connectors never retry
  internally), `ConnectorHostException`, `RestoreException`.
- **Determinism**: byte-stable writers (LF line endings, final newline, explicit ordering) for every
  `.pz` artifact. Golden-file tests (sample projects, snapshot-compared compile output) are the
  determinism regression net — golden changes must be sanctioned per-case and explained line-by-line
  in review. No `DateTime.Now`-style nondeterminism; time goes through injectable `TimeProvider`.
- **ABI changes are additive-only**: no `ISourceConnector2`; growth via new capability interfaces +
  `ConnectorCapabilities` flags. The Abstractions reference allowlist (Apache.Arrow only) is fixed.
  TestKit additions must not break existing subclasses (virtual-with-default).
- **Secret/PII hygiene**: no connection config or SQL text in planner Reason strings, `plan.json`, or
  events; `SetupStatements` (CREATE SECRET etc.) are never logged unredacted. Generated SQL uses typed
  literals and `Quote` (injection-safety pattern).
- **Tests**: docker suites must SKIP (not fail) without docker; no wall-clock-sleep tests — use
  gate-based determinism.
- **`docs/events.md` is a stability contract**: event fields are append-only; renaming/removing a
  field or event name is breaking.
- **Terminology: "dispatch"/"dispatcher", never "scheduler".** Within-run dependency-ordered dispatch
  is `RunOrchestrator` in `Pz.Engine.Dispatch` — "scheduler" reads as cron/Airflow to data engineers,
  which pz deliberately is not. Reserve "scheduler"/"scheduling" for genuinely external triggering
  (Windows Task Scheduler, Airflow, run spacing). Two deliberate exceptions stay: the
  `RetryScheduled`/`retry_scheduled` event (an events.md contract, and a retry genuinely *is*
  scheduled) and "no orchestration/scheduling" in the v1 non-goals.
- **Comments state the constraint, not its provenance.** Write the rule a reader needs — why an
  ordering is load-bearing, who owns an Arrow batch, which quoting rule a dialect requires — never a
  citation to a document outside this repository.
- Versioning is MinVer from git tags (`v*` prefix); releases are tag-triggered and publish via NuGet
  trusted publishing (see `CONTRIBUTING.md`).
- **Every release tag gets a `CHANGELOG.md` entry, in the same PR that cuts the tag.** Keep a
  Changelog format, breaking changes first with a migration note. No tag without one.
