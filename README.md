[![PipelineZ](https://raw.githubusercontent.com/pipelinez/pz/main/assets/brand/pz-logo.svg)](https://pipelinez.dev)

[![CI](https://github.com/pipelinez/pz/actions/workflows/ci.yml/badge.svg)](https://github.com/pipelinez/pz/actions/workflows/ci.yml)
[![NuGet](https://img.shields.io/nuget/v/pz?color=blue)](https://www.nuget.org/packages/pz)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/pipelinez/pz/blob/main/LICENSE)

# AI-first data pipelines

`pz` is a command-line tool for building data pipelines with an AI assistant. You tell the assistant
what data you need and where to put it. The assistant writes the SQL, and `pz` checks it and reports
any mistakes back.

The finished pipeline is a normal SQL file in your repo. `pz` runs it with
[DuckDB](https://duckdb.org) on your laptop, on a server or in CI. The assistant is only needed to
write or change a pipeline, not to run it. If you know SQL, you can write pipelines without one.

[![An assistant writes a pipeline. pz rejects its first draft, accepts the second, and refuses to run it for real. A person reads the SQL and runs it.](https://raw.githubusercontent.com/pipelinez/pz/main/assets/readme-demo.svg)](https://pipelinez.dev)

*A real session with Claude Code and pz 0.31, shortened.*

## Try it with your assistant

You need the [.NET 11 SDK](https://dotnet.microsoft.com/download/dotnet/11.0). The sample project
brings its own data, so there is no database or Docker to set up.

```console
$ dotnet tool install --global pz
$ pz init shop --template sample
$ cd shop
$ pz mcp init claude-code --allow-data
```

The last command connects Claude Code. Use `vscode`, `copilot-cli` or `opencode` for the others; any
other MCP client can [connect by hand](https://pipelinez.dev/how-to/use-with-an-ai-agent/).

Open your assistant in that folder and give it a job:

> Finance wants a list of customers by how much they spent: email, number of orders, total. Write it
> to the lake as CSV and call it customer_spend. Try it in the sandbox before you tell me it's done.

Read the SQL it wrote in `pipelines/customer_spend.sql`. If it looks right, run it yourself:

```console
$ pz run customer_spend
...
ok customer_spend 2 rows 3ms
ok lake.customer_spend 2 rows 2ms
run 20261228T081247489Z-d6a9: 6 succeeded, 0 failed, 0 skipped
```

**No assistant?** The sample already has pipelines in it. Run them with `pz run --all`, then follow the
[quickstart](https://pipelinez.dev/quickstart/).

## What the assistant is allowed to do

By default it can't see your data or run anything. You can allow more when you start `pz`.

| Setting | What the assistant can do |
| --- | --- |
| `pz mcp` | Read the project, write pipelines, check them and plan a run. It can't see your rows or move data. |
| `--allow-data` | Also look at sample rows and do sandbox runs, which write nothing real. Those rows go to your AI provider. Columns you mark `pii: true` stay masked. |
| `--allow-run` | Also run pipelines for real. |
| `policy.yml` | Narrow any of this: which connections it may use, how many rows it may write, what needs your approval. |

For example, this policy lets it run pipelines, but only plans you approved:

```yaml
# policy.yml
version: 1
environments:
  default:
    agent:
      run: real
      approval: [replace, merge, append, full_refresh]
```

You approve a plan by typing `pz approve` in your own terminal. If the pipeline changes afterwards, the
approval no longer counts. [How policies and approvals work](https://pipelinez.dev/concepts/policy-and-approvals/)

These limits cover what an assistant does through `pz`. One that has its own terminal on the same
machine can go around them, so keep production passwords out of its reach.

## What you keep

Each pipeline is one SQL file that anyone on the team can read and change:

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

## What it does on every run

This is the same for pipelines you write and pipelines an assistant writes.

**Finds mistakes before touching data.** `pz validate` checks your config and your SQL without
running anything. Every error has a code, a place and a hint, so a person or an assistant can fix it:

```console
$ pz validate
error PZ0401: Binder Error: Table "o" does not have a column named "amout"
 --> pipelines/orders_enriched.sql
  = hint: fix the SQL or the declared columns: contract
```

**Shows what would change.** `pz run --sandbox` tries a pipeline on a small slice of the data, writes
nothing real, and reports what a real run would do.
[Sandbox runs](https://pipelinez.dev/how-to/try-a-change-in-a-sandbox/)

**Stops bad data.** Declare that ids are unique or an email is never empty, and the run fails when that
isn't true. A check can also block the write, so the last good table stays in place.
[Checks](https://pipelinez.dev/concepts/checks/)

**Loads only what's new.** Add `where updated_at > {{ watermark('raw', 'orders') }}` and `pz`
remembers where the last successful run stopped.
[Incremental loads](https://pipelinez.dev/concepts/incremental-loads/)

**Picks up after a failure.** `pz retry` re-runs what failed or was skipped and reuses the data
that already loaded.

## What it connects to

These are built in:

- **Files and storage:** local files, S3, Azure Blob Storage, Google Cloud Storage, SFTP
- **Databases:** PostgreSQL, SQL Server, MySQL, SQLite, DuckDB, MotherDuck, Quack
- **Lakehouse:** Iceberg, DuckLake
- **APIs:** HTTP

Snowflake, BigQuery, Databricks, Kafka, MongoDB and others are
[separate packages](https://pipelinez.dev/connectors/external/). You can also
[write your own](https://pipelinez.dev/how-to/author-a-connector/).

## Is it right for you?

`pz` fits when you want scheduled batch jobs in SQL, kept in git, without running a data platform.

It is not a streaming system, and it has no scheduler of its own: cron, CI or Airflow starts it, and
the exit code says how it went.

It is also still **v0.x**. It is tested and usable for real work, but minor versions can bring
breaking changes. Each one is listed in the [changelog](https://github.com/pipelinez/pz/blob/main/CHANGELOG.md) with what to edit, and the
[versioning policy](https://pipelinez.dev/versioning/) says what you can rely on.

## Learn more

- [Use pz with an AI assistant](https://pipelinez.dev/how-to/use-with-an-ai-agent/): connect it and choose what it may do
- [Tutorial](https://pipelinez.dev/tutorial/): build a pipeline from scratch
- [Documentation](https://pipelinez.dev/docs/): concepts, how-to guides and reference
- [CLI reference](https://pipelinez.dev/reference/cli/): every command, or run `pz --help`
- [Issues](https://github.com/pipelinez/pz/issues): report a bug or ask for something
- [Contributing](https://github.com/pipelinez/pz/blob/main/CONTRIBUTING.md): build `pz` and send a change

MIT licensed. See [LICENSE](https://github.com/pipelinez/pz/blob/main/LICENSE).
