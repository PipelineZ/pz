select o.id, (select sum(qty) from staging.items i where i.order_id = o.id) as q from staging.orders o
