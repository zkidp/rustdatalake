-- Source: TPC-H Specification v3.0.1, Query 6 (Forecasting Revenue Change Query, §2.4.6)
-- Validation parameters: DATE = '1994-01-01', DISCOUNT = 0.06, QUANTITY = 24
-- Dialect adaptation: none.
select
    sum(l_extendedprice * l_discount) as revenue
from
    lineitem
where
    l_shipdate >= date '1994-01-01'
    and l_shipdate < date '1994-01-01' + interval '1' year
    and l_discount between 0.06 - 0.01 and 0.06 + 0.01
    and l_quantity < 24;
