select a.id, b.id as other_id, b.amount from staging.orders a join staging.orders b on a.customer_id = b.customer_id
