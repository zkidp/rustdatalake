-- Source: TPC-H Specification v3.0.1, Query 3 (Shipping Priority Query, §2.4.3)
-- Validation parameters: SEGMENT = 'BUILDING', DATE = '1995-03-15'
-- Dialect adaptation: applied `limit 10` corresponding to specification row limit (`:n 10`).
select
    l_orderkey,
    sum(l_extendedprice * (1 - l_discount)) as revenue,
    o_orderdate,
    o_shippriority
from
    customer,
    orders,
    lineitem
where
    c_mktsegment = 'BUILDING'
    and c_custkey = o_custkey
    and l_orderkey = o_orderkey
    and o_orderdate < date '1995-03-15'
    and l_shipdate > date '1995-03-15'
group by
    l_orderkey,
    o_orderdate,
    o_shippriority
order by
    revenue desc,
    o_orderdate
limit 10;
