<a href="https://pipelinez.dev"><img src="https://raw.githubusercontent.com/pipelinez/pz/main/assets/brand/pz-logo.svg" alt="PipelineZ" height="48"></a>

[![CI](https://github.com/pipelinez/pz/actions/workflows/ci.yml/badge.svg)](https://github.com/pipelinez/pz/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/pipelinez/pz/blob/main/LICENSE)

`pz` is a command-line tool that moves data from one place to another, using SQL you write. You say
where the data lives and what you want done to it. `pz` works out the order, runs it on
[DuckDB](https://duckdb.org), checks the results and writes them out.

There is no server to set up. A project is a folder of text files, and it runs the same on your
laptop, in CI or from cron.

## Try it

You need the [.NET 11 SDK](https://dotnet.microsoft.com/download/dotnet/11.0). The sample project
brings its own data, so there is no database or Docker to set up.

```console
$ dotnet tool install --global pz
$ pz init demo --template sample
$ cd demo
$ pz run --all
ok raw.customers 3 rows 44ms
ok raw.orders 3 rows 51ms
ok stg_orders 3 rows 29ms
ok order_totals 2 rows 35ms
ok orders_enriched 3 rows 45ms
ok orders_enriched:not_null(id,email) 0 rows 14ms
...
run 20261225T052021338Z-e4db: 12 succeeded, 0 failed, 0 skipped

$ cat out/order_totals/*.csv
customer_id,total
1,67.5
2,15.75
```

The [quickstart](https://pipelinez.dev/quickstart/) explains what just happened, step by step.

## What you write

Each pipeline is one SQL file. This one is from the sample project:

```sql
-- pipelines/orders_enriched.sql
INSERT INTO {{ sink('lake', 'orders_curated') }}
select
    o.id,
    o.amount,
    c.email
from {{ ref('stg_orders') }} as o
join {{ source('raw', 'customers') }} as c
  on c.id = o.customer_id
```

- `source()` reads from outside.
- `ref()` uses the result of another pipeline, so `pz` knows to run that one first.
- `sink()` writes the result somewhere.

The names `raw` and `lake` come from `connections.yml`, which says where each place is:

```yaml
# connections.yml (shortened)
raw:
  connector: localfiles
  entities:
    customers:
      read: { path: data/customers.csv, format: csv }

lake:
  connector: localfiles
  root: out
  entities:
    orders_curated:
      write: { format: parquet, strategy: replace }
```

Here both are local folders. To read from Postgres instead, you change the connection and usually
leave the SQL alone.

## What it does for you

**Finds mistakes before touching data.** `pz validate` checks your config and your SQL without
running anything:

```console
$ pz validate
error PZ0401: Binder Error: Table "o" does not have a column named "amout"
 --> pipelines/orders_enriched.sql
  = hint: fix the SQL or the declared columns: contract
```

**Loads only what's new.** Add `where updated_at > {{ watermark('raw', 'orders') }}` and `pz`
remembers where the last successful run stopped.
[Incremental loads](https://pipelinez.dev/concepts/incremental-loads/)

**Checks the results.** Declare that ids are unique or an email is never empty, and the run fails
when that isn't true. [Checks](https://pipelinez.dev/concepts/checks/)

**Picks up after a failure.** `pz retry` re-runs what failed or was skipped and reuses the data
that already loaded.

**Shows its plan.** `pz plan` prints how each step would run and a memory budget, before you commit
to anything.

## What it connects to

These are built in:

- **Files and storage:** local files, S3, Azure Blob Storage, Google Cloud Storage, SFTP
- **Databases:** PostgreSQL, SQL Server, MySQL, SQLite, DuckDB, MotherDuck, Quack
- **Lakehouse:** Iceberg, DuckLake
- **APIs:** HTTP

Snowflake, BigQuery, Databricks, Kafka, MongoDB and others are
[separate packages](https://pipelinez.dev/connectors/external/). You can also
[write your own](https://pipelinez.dev/how-to/author-a-connector/).

## Working with an AI assistant

An assistant can write the pipelines while you review them. This connects Claude Code to your
project; VS Code, Copilot CLI and OpenCode work too:

```console
$ pz mcp init claude-code
```

Through `pz`, the assistant can edit the project and check its own work. It can't run pipelines or
see your rows unless you allow it. An assistant that has its own terminal can get around those
limits, so keep production passwords out of its reach.
[Using pz with an AI agent](https://pipelinez.dev/how-to/use-with-an-ai-agent/)

## Is it right for you?

`pz` fits when you want scheduled batch jobs in SQL, kept in git, without running a data platform.

It is not a streaming system, and it has no scheduler of its own: cron, CI or Airflow starts it, and
the exit code says how it went.

It is also still **v0.x**. It is tested and usable for real work, but minor versions can bring
breaking changes. Each one is listed in the [changelog](https://github.com/pipelinez/pz/blob/main/CHANGELOG.md) with what to edit, and the
[versioning policy](https://pipelinez.dev/versioning/) says what you can rely on.

## Learn more

- [Tutorial](https://pipelinez.dev/tutorial/): build a pipeline from scratch
- [Documentation](https://pipelinez.dev/docs/): concepts, how-to guides and reference
- [CLI reference](https://pipelinez.dev/reference/cli/): every command, or run `pz --help`
- [Issues](https://github.com/pipelinez/pz/issues): report a bug or ask for something
- [Contributing](https://github.com/pipelinez/pz/blob/main/CONTRIBUTING.md): build `pz` and send a change

MIT licensed. See [LICENSE](https://github.com/pipelinez/pz/blob/main/LICENSE).
