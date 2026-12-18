select o.id as oid, c.id as cid from staging.orders o full join staging.customers c on o.customer_id = c.id
