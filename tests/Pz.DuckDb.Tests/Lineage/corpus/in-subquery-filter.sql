select id from staging.orders where customer_id in (select id from staging.customers where region = 'eu')
