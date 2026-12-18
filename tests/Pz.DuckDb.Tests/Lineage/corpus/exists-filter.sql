select id from staging.orders o where exists (select 1 from staging.items i where i.order_id = o.id)
