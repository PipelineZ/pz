select * from staging.orders pivot (sum(amount) for status in ('a', 'b'))
