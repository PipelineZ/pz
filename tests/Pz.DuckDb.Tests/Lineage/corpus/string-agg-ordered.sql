select string_agg(status, ',' order by created_at) as s from staging.orders
