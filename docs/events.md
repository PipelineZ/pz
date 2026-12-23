# Run events (`--log-format json` NDJSON contract)

`pz run`/`pz test --log-format json` write one JSON object per line (NDJSON) to stdout — one object
per run event, in the order the engine published them. Every object shares three envelope fields:

| Field | Type | Description |
|---|---|---|
| `event` | string | The event's snake_case name (record name minus the trailing `Event`, e.g. `NodeCompletedEvent` → `node_completed`). |
| `at` | string | UTC timestamp, `yyyy-MM-ddTHH:mm:ss.fffZ` (millisecond precision, `Z` suffix). Stamped by an injectable `TimeProvider` (production always `TimeProvider.System`). |
| `runId` | string | The run identity shared with `run_results.json`'s `runId` field. |

Every other field below is specific to that `event` value. **Stability promise: fields are
append-only; renaming or removing a field, or an `event` value, is a breaking change.** New fields may
be added to any event without notice; consumers must ignore fields they don't recognize.

Ordering guarantee: for any single node, events are observed as `node_started` → `node_progress`* →
[`retry_scheduled`*] → [`lossy_integer_inference_detected`] → [`ambiguous_date_inference_detected`] → [`source_drift_detected`] → [`merge_key_duplicates_detected`] →
[`profile_computed`] → `node_completed`, because the engine publishes them
from one logical flow per node onto a single-reader channel. Under `--log-sql`, each attempt's `node_sql`
comes after `node_started` and after any `retry_scheduled` for the previous attempt, and before
`node_completed`. Interleaving across concurrently-running
nodes reflects real concurrency and carries no ordering guarantee relative to each other. Exactly one
`run_started` opens the stream and exactly one `run_completed` closes the node stream; a
`retention_swept` line (or, for a sandbox run, a `change_report_written` line) may follow it as the stream's final event (see below).

## `run_started`

Fired once, before any node begins.

| Field | Type | Description |
|---|---|---|
| `projectName` | string | The project's `name:` from `project.yml`. |
| `nodeCount` | number | Size of the effective node set for this run (after `--select` expansion). A `pz retry` run may additionally emit `node_completed` events for carried-forward nodes that lie outside this set, so the count of `node_completed` events can exceed `nodeCount`. |
| `mode` | string | Present only for a sandbox run: `sandbox`. Absent for `pz run`, `pz retry` and `pz test`. |
| `slice` | number | Present only for a sandbox run: the most rows any source read landed. |
| `approvedPlan` | string | Present only when the run was started with an approved plan (`--approved-plan`, MCP `approved_plan`) whose effects hash matched: the `sha256:` hash, so the stream records which reviewed plan the run executed. Absent otherwise. |

## `node_started`

Fired once per node, when the executor begins running it.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Stable content-hash node id (matches `run_results.json`'s `nodes[].id`). |
| `kind` | string | `SourceLoad` \| `Pipeline` \| `Check` \| `SinkWrite`. |
| `name` | string | The node's declared name. |
| `label` | string | Optional (append-only addition). The node's canonical name, what the author wrote and what every pz verb accepts: `raw.orders` for the source load `src_raw__orders`, `orders:not_null(id,email)` for a check. Absent when it equals `name` (pipelines, sink writes). Show `label ?? name`. The same value is written to `run_results.json`'s `nodes[].label`. |

## `node_progress`

Fired zero or more times per node while it is running (batch-cadence, not every row).

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id. |
| `name` | string | Node name. |
| `rows` | number | Rows moved so far. |
| `bytes` | number | Approximate bytes moved so far (derived from Arrow batch buffer sizes). |
| `batches` | number | Batches moved so far. |

Deliberately has no `rate` field: rows/sec is presentation a renderer can derive from successive
events' `at` timestamps — not a value worth baking into the schema contract.

## `retry_scheduled`

Fired once per retry attempt scheduled for a node.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id. |
| `name` | string | Node name. |
| `attempt` | number | The attempt number about to run (1-based, counting the retry itself). |
| `maxAttempts` | number | The retry policy's configured attempt ceiling. |
| `delayMs` | number | Delay before the retry, in milliseconds. |
| `reason` | string | Short human-readable reason for the retry (e.g. the transient error's message). Sanitized the same way a native-engine error is elsewhere (see `NativeStatementRedactor.SanitizeEngineMessage`) before publication, so a connector that echoes a raw DuckDB error into its exception message can never leak a `LINE <n>: ...` statement-echo (and any secret literal it carries) into this event. |

### Retry safety

The engine retry loop (`KindDispatchingExecutor`) only retries a
`PzConnectorException` whose `IsTransient` is true, up to the configured `RetryPolicy.MaxAttempts` — and,
in practice, only `SourceLoad` and `SinkWrite` nodes ever take that path:

- **SourceLoad is safe to retry.** Ingest is all-or-nothing: `DuckSession.IngestArrowAsync` drops the
  destination staging table on any failure (including cancellation) before the exception propagates, so
  a retried attempt always starts from a clean table — it can never append on top of a partially-ingested
  one from an earlier attempt.
- **SinkWrite is safe to retry.** `SinkWriteExecutor` opens a fresh write session per attempt (no session
  state survives across attempts), aborts that session on any write-phase failure before the exception
  propagates (`CommitAsync` is only ever attempted after every batch has been written successfully, and is
  never followed by an Abort), and connectors that write durable files commit via temp-write-then-atomic-move
  — the same pattern `RunResultsWriter` uses for `run_results.json`. A failed attempt therefore never
  leaves a partially-visible output for the next attempt to build on.
- **Pipeline (and Check) nodes are never retried in practice.** Their failures come from plain DuckDB SQL
  exceptions, not `PzConnectorException` — the retry loop's `when (ex.IsTransient ...)` guard never
  matches them, so they fall straight through to the same `PZ0501`-wrapping path a permanent failure does.

## `source_drift_detected`

Fired by a SourceLoad node's drift gate whenever the observed schema
differs from the accepted baseline, under **both** `warn` and `fail` policy — always before that node's
own `node_completed`. `observed` carries the dataset's full new schema (not just the changed columns)
plus `hintsHash`, so an event consumer can implement "accept the new schema" purely from this one event without
a separate schema-fetch round trip. A project whose SourceLoad has no schema baseline configured, or
whose observed schema matches the baseline exactly, never publishes it at all.

Column names and types are fine to log here; connection config is never included, in any field.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id of the SourceLoad node that detected the drift. |
| `connection` | string | The connection name the dataset was read from. |
| `entity` | string | The entity name within that connection. |
| `policy` | string | The drift policy in effect: `warn` \| `fail`. |
| `changes` | array | One entry per column-level difference between the baseline and the observed schema — see below. |
| `observed` | array | The dataset's full observed schema (every column, not just the changed ones) — see below. |
| `hintsHash` | string | Stable digest of the effective read shape (`SchemaDriftDiffer.HashHints`) the observed schema was read under — the same value a subsequent accepted baseline would be keyed by. |

Each entry in `changes`:

| Field | Type | Description |
|---|---|---|
| `kind` | string | `added` \| `removed` \| `retyped`. |
| `column` | string | The column name. |
| `from` | string \| null | The baseline's type for this column. `null` for `kind: added`. |
| `to` | string \| null | The observed type for this column. `null` for `kind: removed`. |

Each entry in `observed`:

| Field | Type | Description |
|---|---|---|
| `name` | string | Column name. |
| `type` | string | Column type, as reported by DuckDB's `DESCRIBE` of the staged table (the schema truth is the actual landed data, never a connector's own schema introspection). |

## `merge_key_duplicates_detected`

Fired by a SinkWrite node when a `strategy: merge` output's staged
input holds more than one row for at least one merge-key group — always after that node's
`node_started` and before its `node_completed`. The in-batch collapse keeps one connector-determined
survivor per key (physical staging order, NOT cursor order — the sink ABI's documented Absorb
contract), so a stale row can win over a newer one while the watermark still advances past both; this
event makes that collapse loud. It is a warning, never a failure: event-log-shaped inputs legitimately
carry duplicate keys, and the fix when order matters is a deterministic dedup (e.g. max-cursor per key)
in the pipeline. A merge output with unique staged keys never publishes it at all, and neither does
one that declares a `duplicates:` policy: under `duplicates: fail` the node fails (`PZ0541`) instead,
and under `duplicates: latest` the survivor is the row with the highest `order_by` values.

Key column names and counts only — never row values, and never connection config.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id of the SinkWrite node whose staged input holds the duplicates. |
| `output` | string | The output's name. |
| `keys` | array | The declared merge `keys:` column names, in declaration order. |
| `duplicateGroups` | number | How many distinct key groups hold more than one staged row. |
| `extraRows` | number | Total staged rows beyond one-per-key — exactly the number of rows the merge collapse will discard. |

## `lossy_integer_inference_detected`

Fired by a SourceLoad node whose connector declared
the read's schema was DuckDB-inferred (a contract-less csv/json `auto_detect` scan) and whose staged
table holds at least one DOUBLE column whose non-null values are all finite whole numbers with at
least one beyond 2^53 — the shape auto-detect produces from a >int64 integer column, where digits may
already have been silently lost (`12345678901234567890` lands as `1.2345678901234567e+19`). Always
after that node's `node_started` and before its `node_completed`. It is a warning, never a failure:
genuinely floating-point data can look integral. The remedy when the column IS an integer key is a
`columns:` contract (`bigint`/`ubigint`/`hugeint`), which loads such values losslessly and fails
loudly on overflow. Columns whose magnitude exceeds the HUGEINT range never fire it — no declarable
integer type could hold them, so they are scientific-notation floats, not corrupted keys. Database
sources never fire it at all: their DOUBLE columns were already doubles at the source.

Column names only — never row values, and never connection config.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id of the SourceLoad node whose staged table holds the suspect column(s). |
| `connection` | string | The connection's name. |
| `entity` | string | The entity's name. |
| `columns` | array | The suspect DOUBLE column names, in staged-schema order. |

## `ambiguous_date_inference_detected`

Fired by a SourceLoad node whose schema-inferred csv
read committed to a day-first/month-first date or timestamp format (e.g. `%d/%m/%Y`) while no staged
value's day exceeds 12 — every value was ambiguous, so the sniffer's field-order pick was a guess and
a month-first (US) source is misread on every row. The two signals are combined deliberately: the
sniffed format alone cannot distinguish "forced by a day->12 value" from "assumed" (both report the
same format string), and the staged data alone cannot distinguish an ambiguous `01/02/2024` from an
unambiguous ISO `2024-02-01`. Always after that node's `node_started` and before its
`node_completed`. It is a warning, never a failure: the data may genuinely be day-first. The escape
hatch when it is not: normalize the source to ISO 8601, or declare the column `varchar` in a
`columns:` contract and parse it explicitly in SQL. Fired once per format family (date, timestamp)
with all suspect columns of that family collected.

Column names and the picked format only — never row values, and never connection config.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id of the SourceLoad node whose staged table holds the suspect column(s). |
| `connection` | string | The connection's name. |
| `entity` | string | The entity's name. |
| `columns` | array | The suspect DATE/TIMESTAMP column names, in staged-schema order. |
| `format` | string | The strftime format the sniffer committed to (e.g. `%d/%m/%Y`). |

## `node_completed`

Fired exactly once per node in the effective set, whatever its outcome (success, failure, or skip). A
`pz retry` run additionally emits one for each carried-forward node (a sink committed by the prior run
and recorded into this retry's results) even though such nodes lie outside the effective set counted by
`run_started.nodeCount` — so a retry can emit more `node_completed` events than that announced count.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id. |
| `kind` | string | `SourceLoad` \| `Pipeline` \| `Check` \| `SinkWrite`. |
| `name` | string | Node name. |
| `label` | string | Optional (append-only addition). The node's canonical name, as on `node_started`; absent when it equals `name`. |
| `status` | string | `success` \| `failed` \| `skipped`. |
| `warning` | string | Optional (append-only addition). A `severity: warn` check that found violations: what it found, the message a failing check would carry. The node's `status` is `success`. Show it as a warning. |
| `blockedBy` | string | Optional (append-only addition). A `SinkWrite` with `status: skipped` because a blocking check (`blocks: sink`) failed: that check's canonical name. |
| `rows` | number | Rows moved by this node. |
| `durationMs` | number | Wall-clock duration of this node, in milliseconds. |
| `errorCode` | string \| null | `PZ####` error code, present only when `status` is `failed`. |
| `errorMessage` | string \| null | Human-readable error message, present only when `status` is `failed`. |
| `timings` | object \| null | See below. `null` for `Pipeline`/`Check` nodes (no channel to measure) and for any node whose execution bypassed the channel-instrumented path (the native-scan/native-copy tiers). Present for `SourceLoad`/`SinkWrite` nodes that went through their Arrow channel. |
| `provenance` | string | Optional (append-only addition). `"reused"` — a retried SourceLoad satisfied from the failed run's staging; `"carried_forward"` — a sink committed by the prior run, recorded into this retry's results. Absent for normally-executed nodes. |
| `ops` | object | Optional (append-only addition). See below. Absent when the node's connector isn't gate-aware, the node ran through a native tier (no .NET operation gate), or the node failed. |
| `partitions` | object \| null | Partition-mode extraction stats `{total, completed, reused, resumed}`; omitted for non-partition-mode nodes and for failed nodes. Counts only — never partition identifiers. |
| `delivery` | object \| null | `{abortSemantics, rowsVisible, resumedRows}` — honest-abort / delivery-resume stats. Omitted for nodes without delivery semantics: only present on a failed sink node whose connector declares non-DiscardsAll abort semantics, or a successful sink node that resumed past a delivery checkpoint. |
| `cdc` | object \| null | `{inserts, updates, deletes, position}` — raw per-op change counts from the last-event-per-key collapse, never net counts. Omitted for every non-cdc dataset; present only on a successful cdc-shaped SourceLoad. |
| `caughtUp` | boolean | Optional (append-only addition). Present only on a successful `SourceLoad` of a windowed dataset with a stop: a YAML `until` (a value, or `now` for the time the run started), or a SQL-declared ceiling that stops at a constant (`least(watermark() + 500, 2000)` stops at 2000; a rolling `watermark() + interval 7 day` has no stop and reports nothing). `true` when the window this run loaded reaches the stop, so the source is caught up once the run commits; `false` while the window falls short. Absent on a `pz retry` node reused from the failed run. A caller driving a backfill repeats `pz run` while any node reports `false`. The same value is written to `run_results.json`'s `nodes[].caughtUp`. |
| `connector` | string | Optional (append-only addition). The connector type the node read or wrote through (`postgres`, `s3`, …). `SourceLoad`/`SinkWrite` that ran through the executor only. |
| `connection` | string | Optional (append-only addition). The connection name from `connections.yml`. Same presence as `connector`. |
| `strategy` | string | Optional (append-only addition). The data-plane tier that actually moved the data: `native_scan`, `native_copy`, `spool` (DuckDB wrote local files the connector delivered) or `arrow`. Present only when a tier ran: absent for a node reused from a prior run, one that failed before a tier began, and one a breaker refused. |
| `stages` | object | Optional (append-only addition). `{extractMs?, ingestMs?, egressMs?, writeMs?, extractStartMs?, ingestStartMs?, egressStartMs?, writeStartMs?}` — each stage's own wall time in the node's last attempt, and when it began counted from the node's start. On the `arrow` tier producer and consumer run concurrently, so stages overlap and do not sum to `durationMs`; `timings` says which side waited. `native_scan` reports only `ingestMs`, `native_copy` and `spool` only `writeMs`. |
| `attempts` | number | Optional (append-only addition). How many times the node was executed (1 + retries). Absent when no attempt ran (a breaker refused it, or the node was skipped or carried forward). |
| `remote` | object | Optional (append-only addition). What the node's connector reported about its own remote system: `{requests?, wireBytes?, remoteMs?, throttled?, cost?, extras?}`. Summed across all attempts and partitions (unlike `stages`, which describe the last attempt), and present on a failed node too. Omitted when the connector reported nothing. The same object is written to `run_results.json`'s `nodes[].remote`. |
| `errorClass` | string | Optional (append-only addition). Present only when `status` is `failed`, together with `errorFingerprint`. A stable failure class, `<kind>` or `<kind>:<detail>`, from a closed vocabulary; the detail is a fixed token, never message text. Kinds: `config`, `connector` (detail: the connector's declared error code, or `unspecified`), `connector_host` (a connector process crashed or broke the protocol), `duckdb` (detail: DuckDB's own error type in lower_snake, such as `binder`, `conversion`, `constraint`, `out_of_memory`, `io`; absent when DuckDB reported none), `io`, `network`, `timeout` (the node timeout, PZ0525/PZ0526), `cancelled`, `check` (a failed check node), `breaker_open` (PZ0506) and `engine` (anything else). Inner exceptions are walked outermost first, so a wrapper does not hide its cause. The same value is written to `run_results.json`'s `nodes[].error.class`. |
| `errorFingerprint` | string | Optional (append-only addition). `fp1:` plus 16 lowercase hex characters: a hash of the error code, the class, the node kind and the connector type. It deliberately leaves out the node name, node id and project, so the same failure groups across projects; a consumer adds the node itself. The same value is written to `run_results.json`'s `nodes[].error.fingerprint`. |
| `diagnostic` | object | Optional (append-only addition). Present only when `status` is `failed`. The failure as a structured diagnostic, the same shape as an envelope error (`diagnostic.schema.json`): `code`, `message`, `file`, `line`, `next_step`, `location`, `nodeId`, `fingerprint`, `retryable`, `docsUrl`. See [Failure diagnostics](#failure-diagnostics). The same object is written to `run_results.json`'s `nodes[].error.diagnostic`. |
| `observed` | object | Optional (append-only addition). A `Check` node that ran (pass, fail or warn): what it measured. See [Data facts](#data-facts). The same object is written to `run_results.json`'s `nodes[].observed`. |
| `dataAsOf` | object | Optional (append-only addition). A succeeded `SinkWrite` with an event-time column: the newest event time in what it wrote. See [Data facts](#data-facts). The same object is written to `run_results.json`'s `nodes[].dataAsOf`. |

A failed `Check` node's `errorMessage` records up to 5 offending row values verbatim (mirrored in
`run_results.json`) — do not enable checks on columns holding sensitive/PII values if that isn't
acceptable for your project (a redaction opt-out is planned).

`timings` (when present):

| Field | Type | Description |
|---|---|---|
| `producerStallMs` | number | Milliseconds spent stalled on the side of this node's channel that generates batches: for `SourceLoad`, the partition reader blocked pushing into the channel (channel full ⇒ ingest is the bottleneck); for `SinkWrite`, the egress reader blocked waiting on DuckDB to produce the next batch (staging query is the bottleneck). |
| `consumerStallMs` | number | Milliseconds spent stalled on the side of this node's channel that consumes batches: for `SourceLoad`, the ingest drain blocked waiting for the next batch (channel empty ⇒ the source is the bottleneck); for `SinkWrite`, the write call blocked on the sink (the sink is the bottleneck). |

Measured with `Stopwatch.GetTimestamp()` deltas around the one batch-level await each side already
performs (never per-row) — see `StallAccumulator` (Pz.Engine). When one side's stall covers at least 60%
of `durationMs`, `pz run`'s text-mode renderers (`ConsoleRenderer`/`LiveTreeRenderer`) print an extra
`hint: <name>: <label> — ...` line right after the node's own line (`source-bound`/`ingest-bound` for
`SourceLoad`, `staging-bound`/`sink-bound` for `SinkWrite`). The hint text is presentation only — every
consumer can recompute it from `timings` and `durationMs` — and is never itself an NDJSON field.

`ops` (when present):

| Field | Type | Description |
|---|---|---|
| `executed` | number | Count of universal-tier operation attempts the connector's operation gate executed for this node (pacing + retry loop). |
| `retried` | number | Count of those attempts that were retried by the gate after a transient, idempotent failure. |
| `throttleWaitMs` | number | Total milliseconds the gate spent waiting on pacing (bucket/budget hints) for this node — never retry backoff. |

Present only for a `SourceLoad`/`SinkWrite` node whose connector is gate-aware and ran through the
universal tier and succeeded — same `run_results.json` `ops` object, just camelCase
field names instead of snake_case.

`partitions` (when present):

| Field | Type | Description |
|---|---|---|
| `total` | number | Total partitions this SourceLoad's plan enumerated. |
| `completed` | number | Partitions the plan finished extracting this run. |
| `reused` | number | Partitions satisfied from a prior run's staged data rather than re-extracted. |
| `resumed` | number | Partitions that resumed a previously in-flight (interrupted) extraction rather than starting over. |

Present only for a partition-mode SourceLoad — same `run_results.json` `partitions`
object, field names unchanged (already single-word, no snake_case/camelCase divergence).

`delivery` (when present):

| Field | Type | Description |
|---|---|---|
| `abortSemantics` | string | The sink's declared abort semantics: `discards_all` \| `best_effort` \| `none`. |
| `rowsVisible` | number | Rows already visible at the destination when the sink aborted, or rows visible after a resumed delivery. |
| `resumedRows` | number | Rows a checkpoint resume skipped re-delivering (`0` on a failure with no prior resume). |

Present only on a failed sink node whose connector declares non-DiscardsAll abort semantics, or a
successful sink node that resumed past a delivery checkpoint — same `run_results.json`
`delivery` object, just camelCase field names instead of snake_case.

`cdc` (when present):

| Field | Type | Description |
|---|---|---|
| `inserts` | number | Raw count of insert-op change rows landed in `<staging>__changes` before the collapse. |
| `updates` | number | Raw count of update-op change rows landed before the collapse. |
| `deletes` | number | Raw count of delete-op change rows landed before the collapse. |
| `position` | string \| null | The opaque candidate token (Postgres LSN / SQL Server CDC log position) this window's cdc partition emitted — the same value `run_results.json`'s `cdc.position` records. `null` when the connector emitted none this window. |

Present only for a successful cdc-shaped (`mode: cdc`) SourceLoad — same `run_results.json` `cdc`
object, just camelCase field names instead of snake_case.

`stages` (when present):

| Field | Type | Description |
|---|---|---|
| `extractMs` | number | Optional. Wall time of the extraction stage (the connector producing batches). |
| `ingestMs` | number | Optional. Wall time of the stage landing data in the staging database. |
| `egressMs` | number | Optional. Wall time of the stage reading the result out of staging. |
| `writeMs` | number | Optional. Wall time of the stage writing to the sink. |
| `extractStartMs` | number | Optional. When the extraction stage began, in ms after the node started (its `node_started`). |
| `ingestStartMs` | number | Optional. When the ingest stage began, in ms after the node started. |
| `egressStartMs` | number | Optional. When the egress stage began, in ms after the node started. |
| `writeStartMs` | number | Optional. When the write stage began, in ms after the node started. |

Each member is omitted when that stage did not run for the node's tier. A stage's start is present exactly when
its duration is. Offsets count from the node's start, not the last attempt's, so on a retried node they include the
earlier attempts and their backoff: `node_started` time + `<stage>StartMs` is when the stage began.

`remote` (when present):

| Field | Type | Description |
|---|---|---|
| `requests` | number | Optional. Requests the connector made to the remote system. Written only when greater than 0. |
| `wireBytes` | number | Optional. Bytes the connector moved over the wire (distinct from the node's Arrow `bytes`). Written only when greater than 0. |
| `remoteMs` | number | Optional. Milliseconds the connector spent waiting on the remote system, summed over requests (concurrent requests overlap, so it can exceed `durationMs`). Written only when greater than 0. |
| `throttled` | number | Optional. Requests the remote system throttled. Written only when greater than 0. |
| `cost` | object | Optional. Provider-specific cost units, below. Written only when the connector named a unit. |
| `extras` | object | Optional. A map of connector-defined metric names to numbers, written in ordinal key order (at most 8, names are connector-prefixed, e.g. `{"cosmos.partitions_scanned": 7}`). Omitted when empty. |

`cost` (when present):

| Field | Type | Description |
|---|---|---|
| `units` | number | Units consumed, summed across the node. |
| `unit` | string | The unit's name as the connector reported it (`ru`, `dbu`, …). |

## Data facts

Two blocks report what the data looked like, not only how the run went. Both are derived from row data, so a value
taken from a cell is withheld (`withheld: "marked"`, the value absent) when its column is marked `redact: true` or
`pii: true` anywhere in the project, under any name, or hidden by any `hide_columns` rule of any environment or
actor; the decision is made on the column before the value is read, so a withheld value is never selected. Counts are
never withheld. `masked: true` (present only when true) says the project marked or hid any column when the run
compiled: a reader serving an AI actor then shows counts only (drops `value` of an `age_seconds` fact, `latest` and
`max`), because a renamed copy of a marked column carries no mark. A newest value that a run secret would alter when
masked is withheld whole. Inner keys are the same in `run_results.json` and the event.

`observed` (a `Check` node):

| Field | Type | Description |
|---|---|---|
| `metric` | string | `null_rows` (not_null: rows where any listed column is null), `duplicate_keys` (unique: key groups with more than one row), `row_count`, `age_seconds` (freshness: the run's time minus the newest value, whole seconds), `unexpected_rows` (accepted_values: non-null rows outside the list) or `violating_rows` (custom_sql: rows the query returned). |
| `value` | number | Optional. The measured number in `unit`. Absent when withheld, and for a freshness check over no non-null date or timestamp. |
| `unit` | string | `rows`, `keys` or `seconds`. |
| `rows` | number | Optional. Rows of the checked relation (the pipeline's staged result for this run; for an incremental pipeline, this run's slice). Absent for `row_count` (it is the value) and `custom_sql`. |
| `bound` | object | `{min?, max?}`, inclusive, in `unit`: `{max: 0}` for the counts that must be zero, the declared `min`/`max` for row_count, `{max: <max_age in seconds>}` for freshness. |
| `passed` | boolean | The check's verdict: true when it found no violation. A `severity: warn` check that did not pass still has `status: success`. |
| `latest` | string | Optional. Freshness only: the newest value, `yyyy-MM-ddTHH:mm:ss.ffffffZ` (a naive TIMESTAMP read as UTC) or `yyyy-MM-dd` for a DATE. |
| `withheld` | string | Optional. `marked` when `value`/`latest` were withheld. |
| `masked` | boolean | Optional. See above. |

`dataAsOf` (a `SinkWrite` node that ran and succeeded, or was carried forward by `pz retry` with the block it recorded
then):

| Field | Type | Description |
|---|---|---|
| `column` | string | The event-time column. |
| `source` | string | `declared` (`event_time: true` on a column entry of the sink entity in connections.yml or of the written pipeline's sidecar), `freshness_check` (the column of the written pipeline's freshness check) or `upstream` (the one incremental cursor or declared event time upstream of the written pipeline). |
| `max` | string | Optional. The newest event time in what was written, same format as `latest`. Absent when withheld, when nothing was written, when every event time was null, or with `reason`. |
| `rows` | number | Rows in what the sink wrote this run. |
| `nulls` | number | Of `rows`, those with no event time. |
| `strategy` | string | `replace`, `append` or `merge`. A table's data is as of `max` for `replace`; for `append` and `merge` it is the greatest `max` over its runs. |
| `withheld` | string | Optional. `marked` when `max` was withheld. |
| `reason` | string | Optional. A declared column that gave no value: not in what was written, not a date or timestamp, or the written pipeline is a view. An inferred column that cannot be used writes no block at all. |
| `masked` | boolean | Optional. See above. |

## `run_completed`

Fired exactly once, after every node in the effective set has reached a terminal status.

| Field | Type | Description |
|---|---|---|
| `status` | string | `success` \| `completed_with_failures` \| `fatal`. |
| `succeeded` | number | Count of nodes with `status: success`. |
| `failed` | number | Count of nodes with `status: failed`. |
| `skipped` | number | Count of nodes with `status: skipped`. |
| `durationMs` | number | Wall-clock duration of the whole run, in milliseconds. |
| `phases` | object | Optional (append-only addition). Milliseconds per phase that ran before this event: `{loadMs, compileMs, validateMs, restoreCheckMs, planMs, executeMs}`. `executeMs` is measured up to this event. `finalizeMs` is never here (finalize runs after it) and appears only in `run_results.json`'s `phases`. |
| `failedNode` | string | Optional (append-only addition). The name of the first node to fail, in completion order (when independent branches fail at once, the one pz recorded first). Absent when no node failed, and on a `fatal` run that stopped before any node failed. The same value is written to `run_results.json`'s `failedNode`. |
| `firstError` | object | Optional (append-only addition). That node's `diagnostic` (see `node_completed`), so a consumer can headline a run's failure from this one event. Present exactly when `failedNode` is. The same object is written to `run_results.json`'s `firstError`. |

`phases` (when present):

| Field | Type | Description |
|---|---|---|
| `loadMs` | number | Optional. Milliseconds in the `load` phase. |
| `compileMs` | number | Optional. Milliseconds in the `compile` phase. |
| `validateMs` | number | Optional. Milliseconds in the `validate` phase. |
| `restoreCheckMs` | number | Optional. Milliseconds in the `restore_check` phase. |
| `planMs` | number | Optional. Milliseconds in the `plan` phase. |
| `executeMs` | number | Optional. Milliseconds in the `execute` phase, measured up to this event. |
| `finalizeMs` | number | Optional. Never present on this event (finalize runs after it). |

Each member is omitted when that phase did not run before this event.

## Failure diagnostics

A failed node carries its failure twice: the legacy `errorCode`/`errorMessage` pair, unchanged, and the
structured `diagnostic` object. A consumer that shows a failure to a person reads `diagnostic`; one that
only needs the code may keep reading `errorCode`, which always equals `diagnostic.code`.

| Field | Type | Description |
|---|---|---|
| `code` | string | `PZ####`. |
| `message` | string | What failed, with no `pz:` guidance folded in (that is `next_step`). For a `Pipeline` or `Check` node only the run's secrets are masked, failing closed: every value the project read from its environment (`${VAR}`, `env()`), every connection or read setting under a credential-named key (header names included) and every credential pair inside a setting, wherever they appear; every other string a connection is configured with (hosts, paths, accounts) and every project var wherever it appears as a whole token, except option words made only of lowercase letters and underscores (`skip`, `csv`); URL userinfo and query strings; authorization values. Other literals stay, so `Could not convert string 'n/a' to INT32` names the value. A `SourceLoad` or `SinkWrite` node keeps every quoted literal masked as well (the `errorMessage` rule), since a connector can echo a credential it minted at run time; so does every node of a project that marks a column `redact: true` or `pii: true`. The secret set applies to every node either way. |
| `file` | string \| null | The project-relative file the failing node was declared in: the pipeline's `.sql`, or the YAML of the connection or output. |
| `line` | number \| null | The 1-based line in `file`, when known. |
| `next_step` | string \| null | What to do next, the text `errorMessage` appends after `pz:`. |
| `location` | object | Optional. `{file, range: {start: {line, col}, end: {line, col}}}`, 1-based, end exclusive, columns in UTF-16 code units. Present for a `Pipeline` node when DuckDB pointed at a position and pz ran the pipeline's SQL as written; a caret on text a template call produced points at the call, and one past a non-ASCII character at the whole line. A pipeline pz rewrote (a `watermark()` comparison, an inlined ephemeral) gets `file` and no `location`. |
| `nodeId` | string | The node id. |
| `fingerprint` | string | Optional. The same value as `errorFingerprint`. |
| `retryable` | boolean | Optional. `true` when running it again unchanged can succeed (the failure class is `network`, `timeout`, `breaker_open` or `connector_host`, or the connector or DuckDB called the error transient, or the code is always transient); `false` when the code can never pass unchanged. Absent when pz cannot tell. `pz explain <code>` gives the code-level verdict, `yes`, `no` or `depends`. |
| `docsUrl` | string | Optional. `https://pipelinez.dev/errors/pz####/`, the code's page. |

`errorMessage` keeps its own rule: every quoted literal masked, the `LINE n:` echo dropped, the
`pz:` guidance appended; the run's secret values (the set above) are masked in it too. It is the field an alert or a log line should carry when the reader may not
be allowed to see row values; `diagnostic.message` is for the people who own the project.

To resume a specific run rather than the newest, `pz retry --run <runId>` (MCP `pz_retry`
`run_id`). It refuses with PZ0552 when a newer run already re-ran any of the nodes it would run, and
it reads sources again instead of reusing that run's staged data. A caller that keeps run artifacts
elsewhere must restore that run's `.pz/runs/<runId>/` before calling it.

## `breaker_state_changed`

Fired whenever a source/sink instance's circuit breaker (`engine.breaker:`) transitions
state. Unlike every other event above, this one is **not** part of any single node's `node_started` →
... → `node_completed` sequence — a breaker is shared by every node of one instance, so this can fire
before, between, or independent of any one node's own lifecycle. A project with no `engine.breaker:`
configured never publishes it at all.

| Field | Type | Description |
|---|---|---|
| `instance` | string | The source/sink instance's key: `conn:<name>` -- the CONNECTION, not the direction, so a database pz both reads and writes trips one breaker (the same instance-scoped granularity as `max_concurrency`). |
| `oldState` | string | `closed` \| `open` \| `half_open`. |
| `newState` | string | `closed` \| `open` \| `half_open`. |
| `trigger` | string | Short human-readable reason for the transition, e.g. `5 consecutive transient failures`, `cool-down elapsed`, `probe succeeded`, `probe failed`. |
| `coolDownMs` | number | The cool-down duration, in milliseconds, for a transition INTO `open` — the greater of `engine.breaker.cool_down` and any `RetryAfter` floor reported by the failure that tripped it. `0` for every other transition (`open` → `half_open`, `half_open` → `closed`), which has no fresh wait to report. |

## `connector_log`

A connector's own log output. Like `breaker_state_changed`, this is **not** part of any single node's
`node_started` → ... → `node_completed` sequence, and it names a connection rather than a node. A
process-hosted connector is started once per node, so a line it logs about its connection arrives once
per entity read through it, and every one is published. An in-process connector's notice about its
connection (e.g. sftp's unpinned host key) is published once per run for each connection and distinct
text. A run whose connectors log nothing never publishes this event.

| Field | Type | Description |
|---|---|---|
| `level` | string | `trace` \| `debug` \| `info` \| `warn` \| `error` \| `critical` \| `unknown`. An in-process connector's connection notice is always `warn`. |
| `connection` | string | The connection this log line belongs to. |
| `message` | string | The connector's own text. A process-hosted connector's message, with the message of any exception logged beside it, has passed through the engine's redaction helper. An in-process connector's notice is written without any configured value in it. |

## `node_sql`

Published only when `pz run` or `pz retry` is given `--log-sql`; without the flag the stream never carries
it. The statement pz is about to hand DuckDB for one node, once per attempt, before it executes, so a
statement that hangs or fails is still captured. Pipeline nodes publish the `CREATE OR REPLACE TABLE|VIEW`
statement after templating and watermark substitution (the typed literal of the stored watermark, or `NULL`
on a first or `--full-refresh` run). `custom_sql` checks publish their violation count query
(`select count(*) from (<sql>) q`); the sample query on failure is not published. SourceLoad and SinkWrite
nodes, built-in check types, and reused or carried-forward nodes publish nothing. `pz test` does not take
the flag. A stored watermark whose cursor column is marked (`redact` or `pii` anywhere in the project, or hidden by
any policy rule) is shown as `NULL /* watermark withheld: the cursor column is marked */` instead of its literal.

**The text can carry secrets.** `env()` inlines an environment variable's value into SQL, and pz has no
masker: a consumer that shows or stores this event must mask it first. So it goes to stdout NDJSON only:
`--log-sql` without `--log-format json` is refused before anything runs (exit 2), and the event is never
persisted (`state.events: true` leaves it out of `pz.run_events`, without counting it in `events_dropped`)
or exported anywhere else.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id. |
| `kind` | string | `pipeline` \| `check` (the DAG's snake_case kind names, unlike `node_started`'s). |
| `name` | string | Node name. |
| `attempt` | number | The attempt this statement belongs to (1-based). |
| `sql` | string | The statement, cut to at most 65,536 UTF-16 characters, never between the halves of a surrogate pair. The statement itself always executes in full. |
| `truncated` | boolean | True when `sql` was cut. |
| `chars` | number | The full statement's length in characters. |

## `profile_computed`

Published once for a node that opted in to profiling (`profile:` on the node, or `profile.default` in
`project.yml`) and succeeded: a SourceLoad, or a Pipeline materialized as a table. It comes right after the node's
own work and before its `node_completed`. A run whose nodes did not opt in never publishes it. The event carries
counts and timing only; the profile itself, with its per-column statistics, is the `profile` block of the node in
`run_results.json`. A profile never fails the node: one that could not be taken is reported with `status`
`skipped`.

| Field | Type | Description |
|---|---|---|
| `nodeId` | string | Node id. |
| `name` | string | Node name. |
| `mode` | string | `basic` (row count and per-column null counts) \| `full` (adds min, max, approximate distinct count, mean, median and the most frequent values of low-cardinality columns). |
| `status` | string | `computed` \| `skipped`. |
| `reason` | string | Present when `status` is `skipped` (`timeout` \| `row_cap` \| `error`), or `column_cap` on a computed profile that stopped at 200 columns. |
| `rowCount` | number | Rows in the node's table. Absent when the profile was skipped before the count. |
| `columns` | number | How many columns the profile covers. |
| `sampled` | boolean | Present, `true`, when the statistics were computed over a row sample (`profile.sample`). |
| `durationMs` | number | Time the profile took, which is not part of the node's own `durationMs`. |

## `retention_swept`

Emitted once at the end of a run when automatic retention (`retention:` in `project.yml`) deleted at
least one `staging.duckdb` or stale `.pz/tmp` workdir. Arrives **after** `run_completed` — it is the
last event of the stream. Absent entirely when `retention: off`, and when the sweep did nothing at
all — nothing swept, no stale workdirs, no failures. Present even when the sweep freed nothing, as
long as at least one deletion failed.

| Field | Type | Description |
|---|---|---|
| `runsSwept` | number | Run directories whose `staging.duckdb` was deleted. |
| `bytesFreed` | number | Total bytes reclaimed, including stale `.pz/tmp` workdirs. |
| `failures` | number | Directories that could not be deleted; the sweep continued past each. |

Counts only. Run-directory names and filesystem paths are deliberately absent.

When `state.artifacts` resolves to a SQL Server store,
`runsSwept` counts whole runs deleted from `pz.runs`/`run_nodes`/`run_events` instead of `staging.duckdb`
files, and those runs contribute nothing to `bytesFreed` (a row count is not a byte count) — only stale
`.pz/tmp` bytes do. Field meanings for the local backend are unchanged.

## `change_report_written`

Emitted once by a sandbox run (`pz run --sandbox`), after `run_completed`, when `change_report.json` has been
written next to the sandbox run's `run_results.json`. A sandbox run never emits `retention_swept`. Absent for every
other run.

| Field | Type | Description |
|---|---|---|
| `path` | string | The report's path relative to the project directory, with forward slashes. |
| `effects` | number | How many effects the report lists as `effects.hash_inputs`: sink writes, watermark advancements and sync advancements the real run would make. |
| `errors` | number | Nodes of the sandbox run that failed. |

The report is information, not a verdict: nothing in it changes the run's exit code.

The event is the only trace of the report on stdout: `--log-format json` prints no report object, so every line of the stream is
a run event. Read the report from `path` (its `summary` is the plain-language account of what each output gains,
loses or retypes).

## CDC admin stream

`pz cdc status --log-format json` and `pz cdc drop --log-format json` write their own NDJSON stream with
the same envelope (`event`, `at`) and no `runId`. These events never appear in a `pz run` stream.

### `cdc_status`

One per `mode: cdc` dataset. A project with no cdc datasets writes no lines.

| Field | Type | Description |
|---|---|---|
| `dataset` | string | `<connection>.<entity>`. |
| `connector` | string | The connection's connector, e.g. `postgres`, `sqlserver`. |
| `adminSupported` | boolean | False when the connector is not registered or has no cdc admin surface; `healthy`, `positionName` and `retainedBytes` are then null. |
| `healthy` | boolean or null | False on an unmet prerequisite, a lost slot or a retention gap; `detail` then carries the remediation. |
| `positionName` | string or null | The replication slot (Postgres) or capture instance (SQL Server). |
| `hasStoredToken` | boolean | Whether pz holds a sync token for this dataset. The token itself is never written. |
| `retainedBytes` | number or null | WAL retained by the slot (Postgres); null on SQL Server. |
| `detail` | string[] | Human-facing lines, no connection config. |

### `cdc_dropped`

Written once when `pz cdc drop` succeeds.

| Field | Type | Description |
|---|---|---|
| `dataset` | string | `<connection>.<entity>`. |
| `connector` | string | |
| `positionName` | string or null | The slot or capture instance as it was before the drop. |
| `serverSideDropped` | boolean | True when server-side state was dropped (Postgres drops the slot). False on SQL Server, where pz never disables cdc. |
| `remediation` | string[] | SQL Server: the `sys.sp_cdc_disable_table` statement to run yourself. Empty otherwise. |
| `stateCleared` | string | `local` or `remote`: which sync-state store the entry was cleared from. |

## Persisting this stream (`state.events: true`)

**Stdout NDJSON remains the contractual surface described by this whole document, unconditionally.**
With `state.events: true` (see [Move state off the local disk](https://pipelinez.dev/how-to/remote-state/)), the same
event stream is *also* persisted into `pz.run_events` (every event except `node_sql`, which stays on stdout only), one row per event, ordered by an explicit
per-run `seq` column rather than insert order, since a batched writer cannot rely on the latter and
`at`'s millisecond precision has real ties. This is an additional consumer of the existing stream, not
a second contract: every row's `event`/payload fields mirror this document's NDJSON shape exactly. The
persisted stream is lossy under sustained overload by design — a bounded in-memory buffer drops events
rather than ever stalling the engine or the console — and a truncated tail is reported as `events_dropped`
on the run's header row (`pz.runs.events_dropped`), never silently. That header row is why
`state.events: true` requires `state.artifacts: true` (`PZ0124`): only `artifacts` writes it, and
without it the drop count would have nowhere to land and the run's `run_events` rows would never be
retention candidates. NDJSON to stdout is never affected
by any of this: it is a separate renderer and always sees every event.

## Example

```json
{"event":"run_started","at":"2026-07-04T10:00:00.000Z","runId":"20260704T100000000Z-ab12","projectName":"hello_pz","nodeCount":3}
{"event":"node_started","at":"2026-07-04T10:00:00.010Z","runId":"20260704T100000000Z-ab12","nodeId":"a1b2","kind":"SourceLoad","name":"src_crm__customers"}
{"event":"node_completed","at":"2026-07-04T10:00:00.041Z","runId":"20260704T100000000Z-ab12","nodeId":"a1b2","kind":"SourceLoad","name":"src_crm__customers","status":"success","rows":3,"durationMs":31,"errorCode":null,"errorMessage":null,"timings":null}
{"event":"run_completed","at":"2026-07-04T10:00:00.120Z","runId":"20260704T100000000Z-ab12","status":"success","succeeded":3,"failed":0,"skipped":0,"durationMs":120}
```
