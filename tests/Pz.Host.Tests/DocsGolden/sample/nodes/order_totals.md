# order_totals

- Kind: pipeline
- Owner: _undocumented_
- File: `pipelines/order_totals.sql`

_undocumented_

## Upstream

- [stg_orders](stg_orders.md)

## Downstream

- [lake.order_totals](lake.order_totals.md)

## Columns

| Column | Type | Description | PII | Derived from |
| --- | --- | --- | --- | --- |
| customer_id | BIGINT | _undocumented_ |  | stg_orders.customer_id |
| total | DOUBLE | _undocumented_ | inherited | stg_orders.amount |
