select s.t from (select sum(amount) as t from (select amount from staging.orders where status = 'ok') i) s
