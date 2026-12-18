with r as (select * from read_csv('x.csv')) select a + 1 as b from r
