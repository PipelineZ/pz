with a(x, y) as (select id, amount from staging.orders) select x, y + 1 as y1 from a
