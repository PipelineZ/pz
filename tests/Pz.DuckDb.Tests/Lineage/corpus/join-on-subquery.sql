select o.id, s.total from staging.orders o join (select customer_id, sum(amount) as total from staging.orders group by customer_id) s on s.customer_id = o.customer_id
