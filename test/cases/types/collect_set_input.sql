-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:120
-- noqa: disable=LT08
select collect_set(map(1, 'a'));

select collect_set(array(map(1, 2)));

select collect_set(v)
from values (cast(null as struct<i: int, a: array<map <int, int>>>)) as t (v)
where false;

select collect_set(distinct v)
from values (map(1, 2)) as inputs (v);

select collect_set(v) filter (where false)
from values (map(1, 2)) as inputs (v);

select collect_set(v) over ()
from values (array(map(1, 2))) as inputs (v);

select collect_set(null);

select collect_set(v)
from values (cast(null as int)) as inputs (v)
where false;

select collect_set(v)
from values (2), (null), (2) as inputs (v);

select collect_list(v)
from values (map(1, 2)), (null), (map(1, 2)) as inputs (v);

select collect_list(v)
from values (array(map(1, 2))) as inputs (v)
where false;

select size(collect_set(make_interval(1))) as interval_count;

select size(collect_set(array(make_interval(1)))) as interval_count;

select collect_set(distinct v)
from values (1), (1), (null) as inputs (v);

select collect_set(v) filter (where v = 2)
from values (1), (2), (null) as inputs (v);

select collect_set(v) over ()
from values (1), (1), (null) as inputs (v);

select collect_set(distinct v) over ()
from values (map(1, 2)) as inputs (v);

select collect_set(v) filter (where false) over ()  -- noqa: AL02, RF04, PRS
from values (map(1, 2)) as inputs (v);

select collect_set(v) filter (where 7)
from values (map(1, 2)) as inputs (v);

select collect_set(cast(null as map <int, int>));

select collect_set(v)
from values (cast(null as int)), (null) as inputs (v);

select collect_list(cast(null as map <int, int>));

select collect_list(array(map(1, 2)));

select collect_set(v) as kept
from values (unhex('00ff')), (unhex('00ff')), (null) as inputs (v);

select collect_set(distinct v) over ()
from values (1) as inputs (v);

select collect_set(v) filter (where false) over ()  -- noqa: AL02, RF04, PRS
from values (1) as inputs (v);

with intervals as (
    select make_interval(0, months, 0, days) as v
    from values (1, 0), (0, 30) as parts (months, days)
)
select
    size(collect_set(v)) as scalar_count,
    size(collect_set(array(v))) as nested_count
from intervals;

select collect_set(v) filter (where rand(5) >= 0)
from values (1) as inputs (v);

select collect_set(v) filter (where rand(5) >= 0)
from values (map(1, 2)) as inputs (v);

select collect_set(v) over (rows between unbounded preceding and current row)  -- noqa: PRS
from values (1) as inputs (v);

select collect_set(v) over (order by v + 1)
from values (1) as inputs (v);

with windows as (
    select collect_set(v) over (order by v + 1) as kept
    from values (1) as inputs (v)
)
select kept from windows;

with windows as (
    select collect_set(v) over (rows between unbounded preceding and current row)  -- noqa: PRS
    from values (1) as inputs (v)
)
select `collect_set(v) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`  -- noqa: RF05
from windows;

with windows as (
    select collect_set(v) over (order by v + 1)
    from values (1) as inputs (v)
)
select `collect_set(v) OVER (ORDER BY (v + 1) ASC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`  -- noqa: RF05, LT05
from windows;

select collect_set(v) filter (where 7) over ()  -- noqa: AL02, RF04, PRS
from values (map(1, 2)) as inputs (v);

select collect_set(v) filter (where 7) over ()  -- noqa: AL02, RF04, PRS
from values (1) as inputs (v);

select collect_set(distinct v) filter (where 7) over ()  -- noqa: AL02, RF04, PRS
from values (map(1, 2)) as inputs (v);
