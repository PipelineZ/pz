with a as (select id, amount * 2 as dbl from staging.orders), b as (select id, dbl + 1 as inc from a) select id, inc from b
