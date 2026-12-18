select id, amount as v from staging.orders union all select order_id, qty from staging.items union select id, 0 from staging.customers
