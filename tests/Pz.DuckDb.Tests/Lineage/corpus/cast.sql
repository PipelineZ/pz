select cast(amount as decimal(10, 2)) as amt, created_at::date as d from staging.orders
