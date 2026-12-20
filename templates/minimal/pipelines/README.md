# Pipelines

Each `.sql` file in this folder is one pipeline, named after its file: `orders_daily.sql` is the
pipeline `orders_daily`. This folder has none yet, so `pz run` has nothing to do.

An example, to copy into `pipelines/orders_daily.sql` once `connections.yml` declares a
`warehouse` connection to read from and a `lake` connection to write to:

```sql
-- Reads dbo.orders from the warehouse connection and writes one row per day to the lake.
INSERT INTO {{ sink('lake', 'orders_daily') }}
select
    cast(created_at as date) as day,
    count(*) as orders,
    sum(amount) as amount
from {{ source('warehouse', 'dbo.orders') }}
group by 1
```

- `source('warehouse', 'dbo.orders')` reads an entity of a connection.
- `sink('lake', 'orders_daily')` writes the result; its options (for example
  `write: { strategy: replace, format: parquet }`) go under `entities: orders_daily:` in
  `connections.yml`.
- `ref('<pipeline>')` reads another pipeline's result.

Data-quality checks for a pipeline go in `pipelines/configs/<pipeline>.yml`. `pz validate` checks
the SQL and config without running anything.
