-- Source: TPC-H Specification v3.0.1, Query 18 (Large Volume Customer Query, §2.4.18)
-- Validation parameters: QUANTITY = 300
-- Dialect adaptation: applied `limit 100` corresponding to specification row limit (`:n 100`).
select
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice,
    sum(l_quantity)
from
    customer,
    orders,
    lineitem
where
    o_orderkey in (
        select
            l_orderkey
        from
            lineitem
        group by
            l_orderkey having
                sum(l_quantity) > 300
    )
    and c_custkey = o_custkey
    and o_orderkey = l_orderkey
group by
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice
order by
    o_totalprice desc,
    o_orderdate
limit 100;
