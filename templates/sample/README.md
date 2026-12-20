# pz_new_project

Scaffolded by `pz init`. This is a runnable PipelineZ project with TWO independent flows over
builtin-connector `localfiles` data:

- **orders** — `stg_orders` (staging/filter) → `orders_enriched` (join to customers, with
  `not_null`/`unique` checks) and `order_totals` (aggregation in `INSERT INTO` form), draining to
  `out/orders_curated/` and `out/order_totals/`
- **products** — `product_catalog`, draining to `out/product_catalog/`

Run one flow (a flow is the named node plus everything upstream and downstream of it), fully
offline:

    pz run orders_enriched
    pz run product_catalog

Because this project has more than one independent flow, bare `pz run` refuses with `PZ0215`;
run everything explicitly:

    pz run --all

Then explore:

- `pz plan` — see the compiled DAG and per-node execution plan without running it
- `pz validate` — check config shape, SQL, and (with `--connect`) live connectivity
- `pz test` — run only the data-quality checks (`not_null`, `unique`, `row_count`, `freshness`, `accepted_values`, `custom_sql`)
- `pz retry` — resume a failed run from where it left off

Project layout:

- `project.yml` — name, version, declared connectors, vars, engine settings
- `connections.yml` — every place pz talks to, and optionally the entities in each
- `pipelines/*.sql` (+ `pipelines/configs/*.yml` sidecars) — one file per transformation
- `data/` — the sample CSVs this template ships with; swap in your own and adjust the reads

Every read and write option lives in `connections.yml`, under `entities: <name>: read:` or
`write:`, so the pipeline SQL only says `source('raw', 'orders')` or `sink('lake', 'order_totals')`.
This is the layout `pz fmt` keeps, and `pz fmt --check` passes on this project as scaffolded. A
`source()`/`sink()` keyword argument is the other spelling of the same option; declaring one entity
in both places is an error (`PZ0341`), and `pz fmt` moves constant keyword arguments into
`connections.yml`.

See `https://pipelinez.dev/quickstart/` for a full walkthrough of every verb.
