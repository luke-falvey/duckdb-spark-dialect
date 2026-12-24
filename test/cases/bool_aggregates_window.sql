-- every / some / any (Spark's BoolAnd / BoolOr under their other names) with OVER, FILTER and DISTINCT

-- @setup
create temporary view bool_agg_t as select * from values (1, true), (1, false), (2, false), (2, null), (3, true) as t(k, v);

select k, v, every(v) over (partition by k order by v), some(v) over (partition by k order by v), any(v) over (partition by k) from bool_agg_t order by k, v;

select every(v) filter (where k = 3), some(v) filter (where k = 2), any(v) filter (where k > 1) from bool_agg_t;

select every(distinct v), some(distinct v), any(distinct v), bool_and(v), bool_or(v) from bool_agg_t;

select k, every(v), any(v) from bool_agg_t group by k order by k;

select 'ab' like any ('a%', 'x') as l, 'ab' not like some ('a%') as n;

select every(v) over (order by k rows between 1 preceding and current row) as w from bool_agg_t order by k, v;
