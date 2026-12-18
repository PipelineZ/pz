with t as (select id, amount + 1 as amt from staging.orders) select * from t
