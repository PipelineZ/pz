# raw.orders

- Kind: source_load
- Owner: sales
- File: `connections.yml`
- Connection: [raw](../connections/raw.md)

One row per order, as the shop booked it

## Downstream

- [stg_orders](stg_orders.md)

## Columns

| Column | Type | Description | PII | Derived from |
| --- | --- | --- | --- | --- |
| amount | DOUBLE | Order value | yes |  |
| customer_id | BIGINT | _undocumented_ |  |  |
| id | BIGINT | _undocumented_ |  |  |
| status | VARCHAR | Shop-side status |  |  |
