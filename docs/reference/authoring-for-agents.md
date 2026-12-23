# Authoring pz projects as an agent

A quick-reference map of the pz authoring surface for an agent working through the `pz` MCP
server's tools. Everything here is **convenience, not ground truth**: it exists to help you write
correct YAML/SQL on the first try and to know which tool to reach for next. If anything here ever
disagrees with what a tool call actually returns — a compile error, a `next_step` hint, a
`pz_project_overview` result — the tool is right and this page is stale. A client that cannot read
MCP resources at all loses nothing it needs: every rule, error code, and next step below is also
what the tools themselves report.

## Project anatomy

A pz project is a directory of YAML and SQL, no registration lists:

```
my-project/
├── project.yml          # identity, connector requirements, engine config, vars
├── connections.yml       # every place pz talks to, and each place's entities
├── pipelines/
│   ├── stg_orders.sql
│   ├── orders_enriched.sql
│   └── configs/
│       └── orders_enriched.yml   # optional sidecar: materialization, tags, checks
└── .pz/                  # generated, gitignored — compiled SQL, run history, watermarks
```

- **`project.yml`** — project name/version, the `connectors:` list (NuGet package + version each
  connector ships as), `vars:` (referenced from SQL via `var('name')`), and `engine:` tuning.
  Minimal example:

  ```yaml
  name: pz_new_project
  version: 0.1.0

  connectors:
    - package: Pz.Connector.LocalFiles
      version: 0.1.0

  vars:
    min_amount: 10
  ```

  `extensions:` lists the DuckDB extensions pipeline SQL calls directly (core or community, e.g.
  `jev`, `spatial`). pz runs `INSTALL`/`LOAD` for each, before any SQL, in every session that runs or
  validates the project — never write `INSTALL`/`LOAD` in a pipeline file. Extensions that connectors
  and file formats need (`httpfs`, `azure`, `iceberg`, …) are not listed. On a machine without
  internet access, the extension file must already be in DuckDB's extensions folder
  (`~/.duckdb/extensions/<duckdb version>/<platform>/`); a failure is PZ0402.

  ```yaml
  extensions:
    - jev
  ```

- **`connections.yml`** — one top-level YAML key per **connection** (a place with credentials);
  there is no `connections:` wrapper and no nested `connection:` key. Connector options sit
  directly under the connection's name. A connection may declare `entities:` for the things
  (tables, files, endpoints) that live there:

  ```yaml
  crm:
    connector: localfiles
    entities:
      orders:
        read:
          path: data/orders.csv
          format: csv
          columns:
            id: bigint
            customer_id: bigint
            amount: double
            status: varchar

  lake:
    connector: localfiles
    root: out   # a source() write lands under out/<entity>/ unless overridden per entity
  ```

  `format:` on a file-place entity (localfiles, s3, gcs, azureblob, sftp) is one of `csv`, `tsv`,
  `parquet`, `json`, `xlsx`, `avro`. Format-scoped options sit beside it, in YAML or as
  `source()`/`sink()` kwargs: `delimiter: "|"` (csv only, one ASCII character; tsv is fixed to tab),
  `layout: ndjson | array` (json only; `ndjson` is the default, `array` is one top-level JSON array
  and is native-tier only, so an sftp read refuses it with PZ0361). An option on the wrong format is
  PZ0362. A read with no `path:` is `<root>/<entity>.<format>`; a sink file is `<entity>.<format>`.
  `xlsx` (read and write, options `sheet:` and `header:`, one workbook per entity) and `avro` (read
  only) use DuckDB's `excel` and `avro` extensions, installed on first use (needs network once per
  machine and DuckDB version, cached under `~/.duckdb/extensions/`); both are native-tier only, so an
  sftp read refuses them with PZ0361. With `header: false` DuckDB names xlsx columns `A1`, `B1`, …, so a
  `columns:` contract must use those names. xlsx write works on localfiles and sftp (an s3/gcs/azureblob
  xlsx sink is PZ0361); xlsx read works on localfiles, s3, gcs and azureblob. An sftp sink writes
  every format through DuckDB: DuckDB writes the file locally and sftp uploads it (the `spool` tier in
  `pz plan`), so its output matches localfiles'.

  A `columns:` type is one of `int`, `bigint`, `double`, `decimal`, `varchar`, `boolean`, `date`,
  `timestamp`, or nested from them: `varchar[]` (list), `int[3]` (fixed size), `struct(name varchar,
  tags varchar[])`, `map(varchar, bigint)` (flat key), nested freely. Quote a nested type inside a
  flow mapping (`{ tags: "varchar[]" }`). A csv or xlsx cell for a nested column holds its JSON text;
  json files and http records hold real objects and arrays. A type that does not parse is PZ0368.

  A `columns:` entry may use the long form `email: { type: varchar, redact: true }` (in YAML or in
  the `source()` kwarg) to mark a sensitive column: `pz preview` shows its values as `•••`. Marks
  do not follow a column into a pipeline's output; mark it again in that pipeline's sidecar.
  On connectors that read JSON records (`http`), the long form also takes `pointer`, a JSON pointer
  into the record: `status: { type: varchar, pointer: /fields/status/name }` lands a nested value
  (a missing step is NULL). Other connectors refuse `pointer` (PZ0301), in `pz validate` and again
  when `pz run` opens the source. Never write `column_pointers` yourself: pz derives it (PZ0101).

  `variant: [payload]` (in YAML or as a kwarg, any connector) turns landed columns of JSON text into
  DuckDB `VARIANT` right after the land: read fields as `payload.a.b`, cast to use them
  (`payload.status::INTEGER`), unnest an array with `unnest(payload.data::VARIANT[])`. A field added
  or removed upstream is not schema drift. On a JSON file (localfiles, s3, gcs, azureblob)
  `variant: [record]` lands each object whole as one `record` column instead of auto-detected
  columns (not with `columns:`). It cannot name the incremental cursor (PZ0367); a named column that
  was not landed, is not text, or holds text that is not JSON fails the read (PZ0547, counting rows).
  A VARIANT column cannot go to a sink that receives rows over Arrow (PZ0546): cast it in the
  pipeline, e.g. `payload::JSON::VARCHAR`. STRUCT, LIST and MAP columns reach `http` (as JSON
  objects and arrays), `postgres` (a list of a flat type as a postgres array, anything else as
  `jsonb`) and `sqlserver` (JSON text in `nvarchar(max)`); `mysql`, `sqlite` and csv/tsv/xlsx files
  get them as JSON text; parquet, json and DuckDB-family sinks keep them nested, sftp included. A file
  sink forced onto the Arrow path (`engine.force_universal`) writes them to json and csv but refuses
  them for parquet. Other Arrow-path sinks refuse them with the same PZ0546 and cast hint. sftp reads
  nested parquet columns back.

  A contract column's long form also takes `description` and `pii`: `email: { type: varchar, pii: true,
  description: Buyer }`. They document and mark the column; they never change what is read.

  An entity does not have to be declared in YAML at all — see [Two surfaces, one
  declaration](#two-surfaces-one-declaration-pz0341) below. `sources:`/`sinks:` directories and a
  top-level `outputs:` block are retired (`PZ0346`/`PZ0347`); everything is one `connections.yml`.

- **`pipelines/*.sql`** — one pipeline per file, named after the file. Extract is
  `{{ source(...) }}`/`{{ ref(...) }}` in the `FROM`; transform is the `SELECT`; load is an
  optional leading `INSERT INTO {{ sink(...) }}`. A pipeline with no `INSERT INTO` is an
  intermediate — it stays valid as long as another pipeline `ref()`s it.

- **`pipelines/configs/<name>.yml`** — optional sidecar matched by pipeline name, for
  `materialization` (`table`/`view`/`ephemeral`), `tags`, data-quality `checks`, and `columns`
  (redaction marks for `pz preview`):

  ```yaml
  # pipelines/configs/orders_enriched.yml
  pipeline: orders_enriched
  materialization: table
  tags: [daily, crm]
  checks:
    - not_null: [id, email]
    - unique: [id]
  columns:
    - name: email
      redact: true
  ```

  The sidecar `columns:` list marks output columns `redact: true` and documents them; it declares no
  types and enforces nothing.

  **Intent: say what things are.** `description` (plain text, at most 2000 characters, never evaluated
  as a template) and `owner` (free text, not empty) are accepted on a pipeline sidecar, on a
  connection, and on an entity; a `columns:` list of `{ name, description, pii }` on a sidecar or an
  entity documents columns, and a sidecar entry may also say `redact: true`:

  ```yaml
  # pipelines/configs/orders_enriched.yml
  pipeline: orders_enriched
  description: Orders joined to their customer, one row per order
  owner: analytics
  columns:
    - { name: email, description: Customer email, pii: true }
  ```

  ```yaml
  # connections.yml
  raw:
    connector: localfiles
    description: CSV files the shop exports each night
    owner: shop-team
    entities:
      orders:                       # an entity may carry intent and no read:/write:
        description: One row per order
        columns:
          - { name: amount, description: Order value, pii: true }
        read: { path: data/orders.csv, format: csv }
  ```

  An entity-level `columns:` entry without a `type` documents a column; a `type` there is documentation
  too, never a contract (declare the contract under `read: columns:`), and mixing typed and untyped
  entries warns (PZ0151). Intent is excluded from every node id: editing a description invalidates no
  retry reuse and no watermark. A documented column the pipeline's output or the entity's declared
  contract does not have is a warning (PZ0404) naming the nearest column and offering a rename fix; a
  malformed or too long description, an empty owner, or a bad `docs:` block is PZ0150.

  `pii: true` hides a column from AI actors only: `pz_preview` shows it as `•••` and `pz_staging_query`
  refuses a run that has one (PZ0612), while a person's `pz preview` is unchanged. `redact: true`
  hides it from everyone. The analysed manifest carries `description`, `owner`, `pii`, and
  `inheritedPii` on a column that derives from a pii column by lineage.

  `project.yml` may carry `docs: { title, intro }` (`intro` a project-relative markdown file) for the
  catalog index. `pz docs [--out dir] [--runs]` writes the catalog as markdown (default `.pz/docs`,
  generated; `--out docs/catalog` to commit it): `index.md`, `connections/<c>.md`, `nodes/<n>.md`, and
  `lineage.md` with a mermaid diagram; text the project did not write reads `_undocumented_`.
  `pz docs --check-coverage [--min N]` writes nothing and exits 2 (PZ0152) when fewer than N percent
  (default 100) of the nodes, or of their known columns, have a description.

  Other check types: `row_count: { min, max }`, `freshness: { column, max_age }`,
  `accepted_values: { column, values }`, `custom_sql: { name, sql }`. Checks are observational —
  a failing check fails the run but never blocks the pipeline's own sink write.

## Two surfaces, one declaration (PZ0341)

Every read or write option can be declared **either** under `connections.yml`'s
`entities: <e>: read:`/`write:`, **or** as a keyword argument on the `source()`/`sink()` call that
uses it — **never both**. There is no merge of the two; a reader of one file sees the whole story
for that entity-side. Kwarg names equal YAML keys at every nesting level, so moving an option
between the two surfaces is cut-and-paste. Declaring the same entity-side in both places is
`PZ0341`.

Read, declared at the call site:

```sql
join {{ source('crm', 'customers', path: 'data/customers.csv', format: 'csv') }} as c
```

Read, declared in YAML instead (`connections.yml`):

```yaml
crm:
  entities:
    customers:
      read:
        path: data/customers.csv
        format: csv
```

Write, declared at the call site:

```sql
INSERT INTO {{ sink('lake', 'orders_curated', format: 'parquet', strategy: 'replace') }}
```

Write, declared in YAML instead:

```yaml
lake:
  entities:
    orders_curated:
      write:
        format: parquet
        strategy: replace
```

An entity that appears in neither `connections.yml` nor as a bare name is not an error — a
`source()`/`sink()` call that names it *is* the declaration. Only an unknown **connection** is an
error (`PZ0201`).

## The template functions

Pipeline SQL is Scriban in sandboxed mode with a small whitelisted function set — no file I/O, no
network, no wall clock:

| Call | Does |
|---|---|
| `source('<connection>', '<entity>', **kwargs)` | Reads an entity, resolves to a staging table name, declares a DAG edge. `**kwargs` are read options per the two-surfaces rule above. |
| `ref('<pipeline>')` | Reads another pipeline's output, resolves to its staging table, declares a DAG edge. Takes no other arguments. |
| `sink('<connection>', '<entity>', **kwargs)` | Must be the pipeline's **leading** `INSERT INTO` marker (whitespace/comments before it are fine). Records the load binding. `**kwargs` are write options per the two-surfaces rule above — `strategy`, `keys`, `duplicates`, `order_by`, `on_delete`, `schema_policy`, `retry` are pz's own names; anything else passes through to the connector unchecked. **The call must fit on one line** — a `sink()`/`source()` split across lines is a template parse error (`PZ0104`). |
| `watermark('<connection>', '<entity>')` | Renders the entity's stored incremental cursor value for a comparison in `WHERE`. Declares the entity incremental **in SQL** — see below. Creates no DAG edge (the paired `source()` call already does). |

A pipeline can feed more than one sink by passing a list of markers instead of one:
`INSERT INTO [{{ sink('a', 'x') }}, {{ sink('b', 'y') }}]` — the query runs once, drains to every
listed output.

## One reader per source (PZ0349)

A source entity is read by exactly one pipeline. Two different pipelines calling
`source('crm', 'orders')` is a compile error (`PZ0349`) — to share a dataset, `ref()` the pipeline
that reads it, not `source()` it a second time. This is also why a SQL-declared incremental's
`WHERE` clause is the whole story for that dataset: there is no second reader that could disagree
about the cursor.

## Incremental reads: watermark()

Declare a source entity incremental by comparing its cursor column against
`{{ watermark('<connection>', '<entity>') }}` in the pipeline's `WHERE` clause — no `columns:`
contract or `sync:` block required for a plain floor:

```sql
INSERT INTO {{ sink('mart', 'mart.orders_current', strategy: 'merge', keys: ['order_id']) }}
select
    order_id,
    customer_id,
    amount,
    status,
    updated_at
from {{ source('erp', 'dbo.orders', partition_column: 'order_id', partitions: 4, retry: { max_attempts: 3 }) }}
where updated_at > {{ watermark('erp', 'dbo.orders') }}
```

The recognized shape is an ordered comparison — `<cursor column>` followed by `>`, `>=`, `<`, or
`<=`, then an expression containing exactly one `watermark()` call and no column references
(flipped spellings, expression-then-operator-then-column, mean the same and are also accepted).
`>`/`>=` are floors (the resume point); `<`/`<=` are ceilings. Anything else — `=`/`!=`, a function
on the cursor side, a column on the value side, a bare `watermark()` outside a comparison — is
`PZ0224`.

**Bounded windows still need a `columns:` contract.** A plain floor (as above) needs no contract at
all — the cursor's type is discovered from the stored watermark or, on the first run, from what the
bound expression evaluates to. But the `initial`/`max_window`/`until` trio (written in SQL as a
`coalesce(...)` floor plus a `least(...)` ceiling, or declared in YAML `sync:`) must be able to
compute its bounds **before the first extraction** — the cursor has to be typed up front, so the
entity needs a declared `columns:` contract (`PZ0213`). A contract-less csv/json entity with a
bounded window therefore still needs a hand-written `columns:` map for the cursor column.

Declare incrementality **either** in YAML (`sync: { mode: incremental }`) **or** in SQL
(`watermark()`), never both for the same entity — `PZ0225`.

## Write modes and the delivery-guarantee consent rule (PZ0214)

`sink()`'s `strategy` is `append` (default), `replace`, or `merge` (needs `keys: [...]`). An
incremental source feeding an `append` sink is **at-least-once** by construction (a re-run or
retry can re-deliver a slice) — pz refuses that pairing at compile time unless you say so
explicitly with `duplicates: 'accept'`:

```sql
-- Incremental extraction paired with an append sink is at-least-once ... pz refuses this
-- pairing at compile time (PZ0214) unless you consent -- which a delta log deliberately does.
INSERT INTO {{ sink('lake', 'issues_log', format: 'parquet', path: 'out/issues/', strategy: 'append', duplicates: 'accept') }}
select id, number, title, state, updated_at
from {{ source('github', 'issues') }}
```

An incremental source feeding `replace` is refused outright (`PZ0335`, no consent escape — a
partial extraction would silently truncate the target). `merge` is effectively-once regardless.

### Duplicate keys in one merge batch

When one run's staged input holds several rows for the same merge key, a merge keeps only one. By
default the sink picks it arbitrarily and the run warns (`PZ0522`). Declare which row wins instead:

```sql
-- keep, per id, the row with the highest updated_at (then seq); NULLs never win
INSERT INTO {{ sink('wh', 'orders', strategy: 'merge', keys: ['id'], duplicates: 'latest', order_by: ['updated_at', 'seq']) }}
-- or refuse the batch outright when any key repeats
INSERT INTO {{ sink('wh', 'orders', strategy: 'merge', keys: ['id'], duplicates: 'fail') }}
```

`duplicates: 'fail'` fails the node with `PZ0541` before anything is written. `duplicates: 'latest'`
needs `order_by` (one column or a list; the highest values win, NULLs sort lowest) and fails with
`PZ0542` when an `order_by` column is missing or when rows that differ tie for the top. Identical rows
that tie are fine. Both values are merge-only, and `order_by` is legal only with `latest`. Both work
with every sink connector: the engine applies them before the write.

## Out-of-process connectors (PCP)

Every external (non-builtin) connector package hosts its connector as a separate OS process —
in-process loading is reserved for builtins — declared in the package's `pz.connector.json`:

- `runtime: "process"` — required for external packages; a package declaring `"dotnet"` (or
  shipping no manifest, which means the same) is refused with `PZ0360`.
- `entrypoints` — a RID → package-relative binary path map, e.g.
  `{"linux-x64": "runtimes/linux-x64/native/pz-mysink", "win-x64": "runtimes/win-x64/native/pz-mysink.exe"}`.
  Resolved with `RuntimeIdentifierGraph` fallback (a package shipping only `linux-x64` is still
  reachable from `linux-musl-x64`), and rejected if a path would resolve outside the package
  directory.
- `sdk: {name, version}` — which SDK built the connector and at what version, distinct from the
  connector's own `name`/entrypoint version. Additive: absent on a manifest written before this
  existed, which reads as an unnamed SDK, never a handshake disagreement. Both SDKs' Hello echoes
  the same name/version, and `pz connectors`/`pz connector test`/PZ0356/PZ0357 show it.
- The host masks `CheckpointableReads`, `CheckpointableWrites`, and `ChangeCapture` until they are
  wired over the wire; declared flags whose ABI interface the host shim does not implement
  (`StreamingPartitions`) take the materialized path. `SyncState` (opaque-token feeds) is honored:
  the connector answers `GetNaturalReadShape` (FEED/FULL per dataset, plan-time, offline) and
  `GetReadState` (the partition's token, pulled by the host after the drain completed). A
  connector that never implements `GetNaturalReadShape` reads as FULL. A FEED dataset always takes
  the arrow path: the token is captured from the drained partition, which a native scan never
  drains, so the planner routes around any native scan the connector offers for it (a native-only
  connector is refused, `PZ0363`).

This is packaging-time detail an agent authoring `connections.yml`/pipelines never touches
directly — the connector's `connector:` name in `connections.yml` and its `ConnectionConfigSchema`/
`DatasetConfigSchema` (from `pz_connector_reference`) look identical either way.

**`allow_unsigned_extensions:`** — a connection-level key, alongside `connector`/`entities`/
`max_concurrency`/`rate_limit`/`retry`, default `false`. A native scan/copy that would load an
unsigned packaged DuckDB extension is refused at plan time (`PZ0359`) unless the connection sets
`allow_unsigned_extensions: true`.

**Writing one in C# — `Pz.Connectors.Sdk`.** Implement `ISourceConnector` and/or `ISinkConnector`
from `Pz.Connectors.Abstractions` exactly as a builtin would, then serve it with one line:
`return await PzConnectorHost.RunAsync(args, new MyConnector());` (or
`RunAsync(args, ctx => new MyConnector(ctx.LoggerFactory))` to log to the host). The SDK answers every
optional RPC from the interfaces your objects actually implement — a source that is not
`INaturalReadShapeSource` answers UNIMPLEMENTED, a partition that is not `ISyncStatePartition` answers
FAILED_PRECONDITION — so declare only capabilities you implement; `pz connector test` fails the rest.
The SDK captures the sync-state token itself when a partition's enumeration completes, before it
writes end-of-stream: set the candidate anywhere before your iterator returns. Two argv modes only:
`--pz-socket <path>` (serve) and `--pz-manifest --out <file>` (write `pz.connector.json` from the
connector object); configuration never travels on argv. Packaging: the project file carries
`<PublishAot>true</PublishAot>` (NuGet restore never sees the SDK's own build files, so the Native
AOT compiler pack is restored only when the project asks for it; a publish that would otherwise fall
back to a CoreCLR layout fails with `PZSDK005`), then `dotnet publish -r <rid>` per platform (Native
AOT by default; `<PzPackaging>self-contained</PzPackaging>` opts out and turns `PublishAot` back
off), then `dotnet pack -p:PzNativeStaging=<dir>` collects every RID under `runtimes/<rid>/native/`
with the generated manifest at the nupkg root — the layout `pz restore` already installs. Set
`<PzProjectDirectoryAnchor>true</PzProjectDirectoryAnchor>` when the connector resolves relative paths
in its own config; `pz` then passes the project directory as the `base_dir` connection option.

**Ambient cloud identity.** `pz` starts every connector process with a cleared environment: only
`PATH`, `HOME`, `TMPDIR`, `LANG`, `LC_ALL` and the proxy variables reach it (plus a few Windows
essentials). A connector that authenticates through a cloud SDK's ambient identity (managed identity,
workload identity, IRSA, ECS task roles, GCP federation) declares the clouds it needs with
`<PzAmbientIdentity>azure;aws</PzAmbientIdentity>` (groups: `aws`, `azure`, `gcp`; an unknown name
fails the pack with `PZSDK006`). The manifest then carries `"ambientIdentity": ["aws", "azure"]`, and
`pz` forwards each listed group's identity variables that are set on the host, for example
`IDENTITY_ENDPOINT`/`IDENTITY_HEADER` (Container Apps, App Service), `AZURE_FEDERATED_TOKEN_FILE`/
`AZURE_CLIENT_ID`/`AZURE_TENANT_ID` (AKS workload identity), `AWS_WEB_IDENTITY_TOKEN_FILE`/
`AWS_ROLE_ARN` (IRSA), `AWS_CONTAINER_CREDENTIALS_*` (ECS, EKS Pod Identity) and
`GOOGLE_APPLICATION_CREDENTIALS`, plus the region and project settings (`AWS_REGION`,
`GOOGLE_CLOUD_PROJECT`). `azure` also carries a service principal configured through the environment
(`AZURE_CLIENT_ID`, `AZURE_TENANT_ID` with `AZURE_CLIENT_SECRET` or `AZURE_CLIENT_CERTIFICATE_PATH`),
so a host that authenticates that way works for the connector too, and the connector receives that
secret. Other variables holding a static secret (`AWS_SECRET_ACCESS_KEY`, `AZURE_STORAGE_KEY`, ...)
are never forwarded: put them in `connections.yml` as `${VAR}`. Likewise, if the host points
`GOOGLE_APPLICATION_CREDENTIALS` at a service-account key file, a package declaring `gcp` can use
that key. `pz restore` prints `receives host identity:
<groups>` under every package that declares any. `pz connector test <package-dir>` spawns with the
same environment a run does; a bare entrypoint has no manifest, so it gets no identity variables. A
group this `pz` does not know is ignored with one warning at load. A Rust connector's `--pz-manifest`
does not write the field yet: add `"ambientIdentity"` to its `pz.connector.json` by hand.

**PCP error codes:**

| Code | Meaning |
|---|---|
| `PZ0354` | No usable entrypoint for this host: unknown `runtime`, no `entrypoints` (or none reachable for this RID), an entrypoint path that is missing or resolves outside the package directory, or a `runtime: "process"` manifest with no `name`. |
| `PZ0355` | The connector executable failed to spawn (exec error, missing/non-executable binary, or no room for a socket path under the temp root). |
| `PZ0356` | Handshake with the spawned connector failed: timeout waiting for `Hello`, malformed `Hello`, or a capability/name mismatch against the manifest. |
| `PZ0357` | Protocol violation during data-plane operations (bad/reused write ticket, malformed Arrow IPC stream). |
| `PZ0358` | The connector process died unexpectedly mid-operation. |
| `PZ0359` | An unsigned packaged DuckDB extension was refused for a native scan/copy; set `allow_unsigned_extensions: true` on the connection to allow it. |
| `PZ0360` | An external connector package declares runtime `"dotnet"` (or ships no manifest) — external connectors are hosted out of process only. Use a `runtime: "process"` (PCP) package or a builtin. |
| `PZ0363` | A token-resumed dataset (feed-shaped, or `sync: {mode: cdc}`) sits on a native-only connector; a native scan never drains the partition the sync token is captured from, so the dataset could never advance. Use a connector with an arrow read path, or a full / cursor-incremental read. |

**`pz connector test <entrypoint-or-package-dir> [--config file.yml]`** — runs black-box PCP
protocol conformance checks against one out-of-process connector, independent of any pz project.
The target is a package directory containing `pz.connector.json` or a bare entrypoint binary;
`--config` names the connection to configure and the `read:`/`write:` dataset(s) to probe (a
`connection:` block plus optional `read: { dataset: ... }` and/or `write: { output: ..., mode: ...,
schema_policy: ... }`). Every applicable vector runs regardless of earlier failures, printed as one
`PASS`/`FAIL`/`SKIP <vector>[: detail]` line each. A connector declaring `SyncState` additionally
runs `sync-state-roundtrip` (FEED shape, one `sync_state` partition, a non-empty token after a full
drain, and that token accepted back as `prior_sync_state`); it is skipped for connectors that do not
declare the flag. Exit codes: `0` every applicable vector passed, `1` one or more vectors failed,
`2` a config/usage problem (bad target, malformed manifest or `--config`) meant no vector could even
be attempted.

## Recommended tool loop

1. **Reference** — read this guide and the relevant documentation page via `pz_docs_list`,
   `pz_docs_search`, and `pz_docs_get`, or call `pz_connector_reference` for the connector's exact
   connection/dataset option schemas and `pz_project_overview` for what already exists in this
   project (connections, entities, pipelines, the compiled DAG).
2. **Author** — write or edit `connections.yml`/`pipelines/*.sql` by hand, or use the authoring
   tools (`pz_add_connection`, `pz_add_entity`, `pz_write_pipeline`, and their `update`/`remove`
   counterparts). Every authoring tool self-verifies after applying and reports the resulting
   errors, so a bad edit is visible immediately, not just on the next `pz_compile`.
3. **Validate** — `pz_compile` (does the DAG build?), then `pz_validate` (config/SQL sanity;
   pass `connect: true` to also probe live connections and fetch real schemas), then `pz_plan`
   (which per-node strategy the engine would use, and why) — cheapest checks first, each one a
   pure read with no side effects (no `manifest.json`/`plan.json`/`schemas.json` written). When an
   error carries a code you do not recognise, `pz_explain` (always available, offline; `code` as
   `PZ0214`, `pz0214` or `0214`) returns its name, area, cause and fix; with no `code` it returns the
   whole catalog. On the CLI the same lookup is `pz explain <code>` and `pz explain --all --json`.
   To see what a change would reach, `pz_lineage` (always available, metadata only) answers column-level lineage:
   `node` is a pipeline name, or `connection.entity` for a source or sink; `column` is optional; `direction` is
   `upstream` (the default for a node), `downstream` or `both` (the default for a column); `depth` limits the hops.
   Each edge has a `class` (`direct`, `derived`, `aggregated` or `opaque`) and a `role`: `output`, or `filter`/`join`
   for a column that only decides which rows come out. An `opaque` edge is a flagged superset with an `opaqueReason`
   (for example `unbound_star`: declare the source's `columns:` or run once), never a guess. On the CLI it is
   `pz lineage <node>[.<column>] [--upstream|--downstream] [--depth N] [--json]`.
4. **Run** (only if the server was started with execution allowed) — `pz_run` to execute a named
   flow (or `all: true` for the whole project), `pz_run_results` to inspect a prior run's node
   outcomes, `pz_retry` to re-run the last failed run reusing staged data where safe. Execution
   tools are absent from the tool listing entirely when the server was not started with
   `--allow-run` — there is nothing to call, not a runtime refusal. `pz_run` also takes `select` (the
   `--select` grammar, instead of `flow_names`) and `vars` (a JSON object, the same as `--vars`).
   **Prefer a sandbox run as the inner loop:** `pz_run` with `sandbox: true` (CLI: `pz run --sandbox`) runs
   the flow for real against the real sources but caps every read at `slice` rows (default 100), writes every
   sink to a DuckDB file under `.pz/sandbox/<run-id>/` instead of its target, reads cdc as a snapshot and
   leaves watermarks, sync state and schema baselines alone. It returns a change report (`change_report.json`):
   start from its `summary` (a headline and, per sink output, a line such as `order_totals: adds order_count
   (BIGINT); 2 rows (real 2)` with `columns_added`, `columns_removed`, `types_changed`, `rows`, `real_rows`);
   then per sink the strategy, merge keys, real target and the rows it would write; per source the watermark
   it would advance; the sink schemas against the real target's columns when `compare` read them
   (`baseline: real_target`), else the columns the last real run wrote (`last_run`), else `none` (no real run has
   written that output yet); check results; the plan. The
   report is information, not a verdict: only a node or check failure changes the exit code, so read the
   report, fix, and run it again before any real run. Counts are of the slice, never of the full volume.
   A sandbox is registered under `--allow-run` or `--allow-data`; `sandbox: false` still needs `--allow-run`;
   sample rows (redacted) and `compare: true` (the real sinks' row counts next to the sandbox's) need `--allow-data`.
   **Policy and approvals.** A project may carry a `policy.yml` that narrows what you may do in this environment.
   Call `pz_policy` (always available, read-only) before planning: it returns your `run` scope (`none`, `sandbox`,
   `real`), the connections you may read and write, the strategies that need an approved plan, the columns hidden from
   you and the budgets. A refusal names a code: PZ0621 (run scope: use `sandbox: true`), PZ0622 (connection), PZ0623
   (an approved plan is required), PZ0624 (write budget), PZ0626 (hidden column). To run something that needs approval,
   call `pz_plan`, show its `effects` and `effects_hash` to the person and ask them to run `pz approve <hash>` in their own
   shell, then run again with `approved_plan` set to that hash: an agent never approves its own plan, and a hash without the
   person's recorded approval (PZ0627) is refused even when it is correct. Never run `pz approve` yourself (PZ0628). The hash covers the effects (what is written where,
   with which strategy, which state advances), not the rows. A run whose effects differ from the approved ones is
   refused (PZ0625) before anything is read. Locally this stops an agent that only has these tools from approving its own plan, but the actor is advisory (a shell
   can change it or write the approval): policy keeps a cooperating agent inside its limits; it is not a sandbox against a
   hostile one. px enforces it server-side.
5. **Look back** — `pz_runs` (always available; `limit`, default 20) lists prior runs, newest first:
   `run_id`, `command`, `status`, `started_at`, `finished_at`, `duration_ms`, and the node counts
   `succeeded`/`failed`/`skipped`/`reused`/`carried_forward`. Metadata only: no rows, no error messages
   (`pz_run_results` has the per-node errors: `code`, `message`, and a stable `class` and `fingerprint` for grouping failures, such as `duckdb:binder` or `connector:rate_limited`).
6. **Inspect data** (only if the server was started with `--allow-data`) — `pz_preview` returns a small,
   redacted sample of one source or pipeline node: from a finished run's staging (`run_id`, default the
   latest run) or, with `fresh: true`, computed now from a slice of each source (`slice`, `vars`; never
   writes a sink or state). `limit` is 1-500 (default 50). `pz_staging_query` runs one read-only `SELECT`
   over a finished run's `staging.<name>` tables (`select * from duckdb_tables()` lists them), `limit`
   1-500, with `truncated` telling whether more rows existed; anything but one `SELECT` is refused
   (PZ0545). Redaction marks (`redact: true`) are applied by `pz_preview`, but a query can rename and
   combine columns, so `pz_staging_query` refuses (PZ0612) any run in which some node has a redacted column
   (or whose preview index is missing, as in a run from an older pz) and names those nodes: use
   `pz_preview` for them, or drop `redact: true` if the column is not sensitive. A column marked
   `pii: true` is masked the same way by `pz_preview` and refused the same way by `pz_staging_query`: both
   treat the agent as an AI actor. (`pz staging query` and `pz preview` on the CLI are unchanged.)

   `pz_profile` (`node`, `run_id`, `column`, `history`) returns a node's recorded data profile: row count and
   per-column null counts, and for a node declared `profile: full` also min, max, approximate distinct count,
   mean, median and the most frequent values of low-cardinality columns. Only nodes that opted in
   (`profile:` on the node, or `profile: { default: basic }` in `project.yml`) have one (PZ0370 otherwise). It
   reads `run_results.json` and runs nothing; `history` adds the node's earlier runs and the change against the
   run before, which is how a drop in rows or a jump in nulls shows up. min, max, median and frequent values are
   withheld for a `redact: true` column, and a run in which any profile withheld a column is answered with
   counts only. Since pz 0.30.0 the answer is counts only whenever the project marks any column (`redact` or
   `pii`, on any node), the run marked any, or the policy hides any.

   `--allow-data` is a capability of its own, independent of `--allow-run`: these tools put rows of your
   data into the agent's context and so into its model provider, and an operator may want an agent that
   authors (even runs) without ever seeing the data. Without the flag the three tools are absent from the
   tool listing, not refused; `pz mcp init --allow-data` bakes the flag into the generated client entries.

Every tool's error response carries a `code` (`PZ####`), a `message`, and a `next_step` — trust
that over any generic advice above when they disagree.

An error (or warning) may also carry `location` (the `file` and a `range` with 1-based `line`/`col`, UTF-16
columns, end exclusive), `related` places, `params`, a `fingerprint` and `fixes[]`: each fix has a `title` and
`edits[]` of `{file, range, newText}` (a fix that creates a file has an edit with no `range`). A fix is offered
only when its edits are total. To apply one, call `pz_apply_fix` with the diagnostic's `fingerprint` (or its
`code`, `file` and `line`) and a `fix_index` (default 0): the project is checked again, all edits are applied to
every file or none, and a diagnostic the files no longer produce is refused (PZ0614). Read the title before you
apply it: "Accept at-least-once delivery" records a delivery decision, so pick it only when duplicates are acceptable.
The console shows each error's first fix under it; `pz validate --show-fixes` and `pz compile --show-fixes` list
every title, and the edits are in `--json`. `pz validate --fix` applies every fix that needs no choice (the
diagnostic has one fix, and that fix is one edit), then validates again.
