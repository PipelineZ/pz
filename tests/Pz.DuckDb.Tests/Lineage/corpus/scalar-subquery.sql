select id, (select max(qty) from staging.items) as top_qty from staging.orders
