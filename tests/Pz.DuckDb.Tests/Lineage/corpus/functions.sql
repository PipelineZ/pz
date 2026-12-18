select upper(status) as u, strftime(created_at, '%Y') as y, amount * 1.1 as gross from staging.orders
