# product_catalog

- Kind: pipeline
- Owner: _undocumented_
- File: `pipelines/product_catalog.sql`

_undocumented_

## Upstream

- [raw.products](raw.products.md)

## Downstream

- [lake.product_catalog](lake.product_catalog.md)

## Columns

| Column | Type | Description | PII | Derived from |
| --- | --- | --- | --- | --- |
| id | BIGINT | _undocumented_ |  | raw.products.id |
| name | VARCHAR | _undocumented_ |  | raw.products.name |
| price | DOUBLE | _undocumented_ |  | raw.products.price |
