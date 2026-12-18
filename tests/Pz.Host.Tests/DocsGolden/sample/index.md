# Sample catalog

Everything the sample project moves, in one place.

## Sources

| Node | Owner | Description |
| --- | --- | --- |
| [raw.customers](nodes/raw.customers.md) | _undocumented_ | _undocumented_ |
| [raw.orders](nodes/raw.orders.md) | sales | One row per order, as the shop booked it |
| [raw.products](nodes/raw.products.md) | _undocumented_ | _undocumented_ |

## Pipelines

| Node | Owner | Description |
| --- | --- | --- |
| [order_totals](nodes/order_totals.md) | _undocumented_ | _undocumented_ |
| [orders_enriched](nodes/orders_enriched.md) | _undocumented_ | _undocumented_ |
| [product_catalog](nodes/product_catalog.md) | _undocumented_ | _undocumented_ |
| [stg_orders](nodes/stg_orders.md) | analytics | Orders with the columns the marts need |

## Sinks

| Node | Owner | Description |
| --- | --- | --- |
| [lake.order_totals](nodes/lake.order_totals.md) | _undocumented_ | _undocumented_ |
| [lake.orders_curated](nodes/lake.orders_curated.md) | _undocumented_ | _undocumented_ |
| [lake.product_catalog](nodes/lake.product_catalog.md) | _undocumented_ | _undocumented_ |

## Connections

| Connection | Connector | Owner | Description |
| --- | --- | --- | --- |
| [lake](connections/lake.md) | localfiles | _undocumented_ | _undocumented_ |
| [raw](connections/raw.md) | localfiles | shop-team | CSV files the shop exports each night |

See [lineage](lineage.md) for how the nodes depend on each other.
