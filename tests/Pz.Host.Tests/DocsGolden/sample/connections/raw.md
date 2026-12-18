# raw

- Connector: localfiles
- Owner: shop-team

CSV files the shop exports each night

## customers

Owner: _undocumented_

_undocumented_

| Column | Type | Description | PII |
| --- | --- | --- | --- |
| email | varchar | _undocumented_ |  |
| id | bigint | _undocumented_ |  |

## orders

Owner: sales

One row per order, as the shop booked it

| Column | Type | Description | PII |
| --- | --- | --- | --- |
| amount | double | Order value | yes |
| customer_id | bigint | _undocumented_ |  |
| id | bigint | _undocumented_ |  |
| status | varchar | Shop-side status |  |

## products

Owner: _undocumented_

_undocumented_

| Column | Type | Description | PII |
| --- | --- | --- | --- |
| id | bigint | _undocumented_ |  |
| name | varchar | _undocumented_ |  |
| price | double | _undocumented_ |  |
