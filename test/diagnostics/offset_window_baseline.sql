-- @matrix spark.sql.ansi.enabled=false,true
-- noqa: disable=LT08
select lag(v, 1, d) over (order by n) as array_default
from values (1, array(1), array('7')) as t (n, v, d);

select lead(v, 1, d) over (order by n) as map_default
from values (1, map(1, 2), map(3, '7')) as t (n, v, d);

with
window_values as (
    select lead(v, 1, '1') over (order by n) as next_value
    from values (1, interval '2' day) as t (n, v)
)
select
    typeof(next_value) as value_type,
    next_value
from window_values;

select lag(v, 1, d) over (order by n) as interval_hours
from values (1, interval '2' hour, '-3') as t (n, v, d);

select
    lag(v, 1, d) over (order by n) as previous_instant,
    lead(v, 1, d) over (order by n) as next_instant
from values (1, timestamp '2000-01-01', '2021-03-14 02:30:00+05:00') as t (n, v, d);
