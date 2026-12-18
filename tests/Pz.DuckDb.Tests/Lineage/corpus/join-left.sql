select o.id, c.region from staging.orders o left join staging.customers c on o.customer_id = c.id and c.region = 'eu'
