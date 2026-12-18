# Lineage

Each node depends on the nodes with an arrow into it.

```mermaid
graph LR
  n0["lake.order_totals"]
  n1["lake.orders_curated"]
  n2["lake.product_catalog"]
  n3["order_totals"]
  n4["orders_enriched"]
  n5["product_catalog"]
  n6["raw.customers"]
  n7["raw.orders"]
  n8["raw.products"]
  n9["stg_orders"]
  n3 --> n0
  n4 --> n1
  n5 --> n2
  n6 --> n4
  n7 --> n9
  n8 --> n5
  n9 --> n3
  n9 --> n4
```
