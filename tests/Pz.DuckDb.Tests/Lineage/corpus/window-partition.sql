select id, row_number() over (partition by customer_id order by created_at) as rn, sum(amount) over (partition by customer_id) as tot from staging.orders
