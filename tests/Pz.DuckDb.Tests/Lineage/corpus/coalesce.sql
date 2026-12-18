select coalesce(status, 'none') as s, coalesce(amount, id) as a from staging.orders
