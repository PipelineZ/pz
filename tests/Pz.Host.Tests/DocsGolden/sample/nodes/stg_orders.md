# stg_orders

- Kind: pipeline
- Owner: analytics
- File: `pipelines/stg_orders.sql`

Orders with the columns the marts need

## Upstream

- [raw.orders](raw.orders.md)

## Downstream

- [order_totals](order_totals.md)
- [orders_enriched](orders_enriched.md)

## Columns

| Column | Type | Description | PII | Derived from |
| --- | --- | --- | --- | --- |
| amount | DOUBLE | Order value | inherited | raw.orders.amount |
| customer_id | BIGINT | _undocumented_ |  | raw.orders.customer_id |
| id | BIGINT | Order id |  | raw.orders.id |
| status | VARCHAR | _undocumented_ |  | raw.orders.status |
