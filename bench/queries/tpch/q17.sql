-- Source: TPC-H Specification v3.0.1, Query 17 (Small-Quantity-Order Revenue Query, §2.4.17)
-- Validation parameters: BRAND = 'Brand#23', CONTAINER = 'MED BOX'
-- Dialect adaptation: none.
select
    sum(l_extendedprice) / 7.0 as avg_yearly
from
    lineitem,
    part
where
    p_partkey = l_partkey
    and p_brand = 'Brand#23'
    and p_container = 'MED BOX'
    and l_quantity < (
        select
            0.2 * avg(l_quantity)
        from
            lineitem
        where
            l_partkey = p_partkey
    );
