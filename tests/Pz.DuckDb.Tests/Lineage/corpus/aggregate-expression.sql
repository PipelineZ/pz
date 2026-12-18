select max(amount) - min(amount) as spread, count(*) filter (where status = 'x') as xs from staging.orders
