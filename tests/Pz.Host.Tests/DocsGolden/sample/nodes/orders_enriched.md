# orders_enriched

- Kind: pipeline
- Owner: _undocumented_
- File: `pipelines/orders_enriched.sql`

_undocumented_

## Upstream

- [raw.customers](raw.customers.md)
- [stg_orders](stg_orders.md)

## Downstream

- [lake.orders_curated](lake.orders_curated.md)

## Columns

| Column | Type | Description | PII | Derived from |
| --- | --- | --- | --- | --- |
| amount | DOUBLE | _undocumented_ | inherited | stg_orders.amount |
| email | VARCHAR | _undocumented_ |  | raw.customers.email |
| id | BIGINT | _undocumented_ |  | stg_orders.id |
