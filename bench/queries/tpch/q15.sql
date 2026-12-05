-- Source: TPC-H Specification v3.0.1, Query 15 (Top Supplier Query, §2.4.15, Approved Query Variant 15a)
-- Validation parameters: DATE = '1996-01-01'
-- Dialect adaptation: uses official TPC-H Approved Query Variant 15a (`with revenue (...) as (...)`,
--   approved February 1998, `dbgen/variants/15a.sql`) instead of `create view` / `drop view`,
--   so the query executes as a single read-only SQL statement against Iceberg catalogs.
with revenue (supplier_no, total_revenue) as (
    select
        l_suppkey,
        sum(l_extendedprice * (1 - l_discount))
    from
        lineitem
    where
        l_shipdate >= date '1996-01-01'
        and l_shipdate < date '1996-01-01' + interval '3' month
    group by
        l_suppkey
)
select
    s_suppkey,
    s_name,
    s_address,
    s_phone,
    total_revenue
from
    supplier,
    revenue
where
    s_suppkey = supplier_no
    and total_revenue = (
        select
            max(total_revenue)
        from
            revenue
    )
order by
    s_suppkey;
