select o.status, c.name from staging.orders o right join staging.customers c on o.customer_id = c.id
