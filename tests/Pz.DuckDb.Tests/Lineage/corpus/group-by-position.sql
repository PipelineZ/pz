select customer_id, count(*) as n from staging.orders group by 1 order by 2
