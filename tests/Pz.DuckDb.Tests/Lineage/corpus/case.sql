select case when amount > 100 then 'big' when status = 'x' then customer_id::varchar else null end as bucket from staging.orders
