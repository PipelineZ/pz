select customer_id, sum(amount) as total, count(*) as n from staging.orders where status = 'ok' group by customer_id having sum(amount) > 100
