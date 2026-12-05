-- Source: TPC-H Specification v3.0.1, Query 13 (Customer Distribution Query, §2.4.13)
-- Validation parameters: WORD1 = 'special', WORD2 = 'requests'
-- Dialect adaptation: none.
select
    c_count,
    count(*) as custdist
from
    (
        select
            c_custkey,
            count(o_orderkey)
        from
            customer left outer join orders on
                c_custkey = o_custkey
                and o_comment not like '%special%requests%'
        group by
            c_custkey
    ) as c_orders (c_custkey, c_count)
group by
    c_count
order by
    custdist desc,
    c_count desc;
