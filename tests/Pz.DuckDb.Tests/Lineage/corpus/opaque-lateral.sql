select o.id, l.x from staging.orders o, lateral (select o.amount + 1 as x) l
