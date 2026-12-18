select * replace (amount * 2 as amount) rename (id as order_id) from staging.orders
