select o.id, c.name from staging.orders o join staging.customers c on o.customer_id = c.id
