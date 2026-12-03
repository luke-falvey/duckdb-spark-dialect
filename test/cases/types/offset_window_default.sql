-- @matrix spark.sql.ansi.enabled=false,true
-- noqa: disable=LT08
select lag(v, 1, cast(null as date)) over (order by n)
from values (1, 1) as t (n, v);

select lead(v, 0, d) over (order by n)
from values (1, date '2000-01-01', 1) as t (n, v, d)
where false;

select
    lag(v) over (order by n) as implicit_default,
    lag(v, 1, null) over (order by n) as explicit_null,
    lead(v, 1, cast(null as int)) over (order by n) as typed_null
from
    values (1, 7), (2, null), (3, 5) as t (n, v)
    order by n;

select
    lead(v, 2, d) over (order by n) as forward_two,
    lag(v, -1, d) over (order by n) as backward_negative,
    lead(v, 0, d) over (order by n) as current_value
from
    values (1, 10000000000l, 7), (2, 20000000000l, 8) as t (n, v, d)
    order by n;

select
    lag(v, 1, d) ignore nulls over (order by n) as previous_value,
    lead(v, 1, d) ignore nulls over (order by n) as next_value
from
    values (1, null, 2), (2, 10.1d, 3), (3, null, 4), (4, 20.2d, 5) as t (n, v, d)
    order by n;

select lag(v, 1, d) over (order by n) as decimal_default
from values (1, cast(123 as decimal(8, 2)), 3) as t (n, v, d);

select lead(v, 1, d) over (order by n) as integral_default
from values (1, 7, -2.9d) as t (n, v, d);

select lag(v, 1, d) over (order by n) as string_default
from
    values (1, 7, '12'), (2, 8, '13') as t (n, v, d)
    order by n;

select lead(v, 1, 'bad') over (order by n) as malformed_default
from values (1, 7) as t (n, v);

select lag(v, 1, date '2000-01-01') over (order by n) as text_default
from values (1, 'v') as t (n, v);

select lag(v, 1, d) over (order by n) as array_default
from values (1, array(1l), array(2)) as t (n, v, d);

select lead(v, 1, d) over (order by n)
from values (1, array(1), array(date '2000-01-01')) as t (n, v, d);

select lag(v, 1, false) over (order by n)
from values (1, 2) as t (n, v);

select lead(v, 1, 2) over (order by n)
from values (1, null) as t (n, v);

select lag(v, 1, 42) over (order by n rows between 1 preceding and 1 preceding) as framed
from
    values (1, 7), (2, 8) as t (n, v)
    order by n;

select lead(v, 1, 42) over (order by n rows between unbounded preceding and current row)
from values (1, 7) as t (n, v);

select lag(v, 1, d) over (order by n)
from values (1, 1l, 17) as t (n, v, d);

select lead(v, n, cast(null as date)) over (order by n)
from values (1, 2) as t (n, v);

select lead(v, 1, d) over (order by n) as unused_bad_default
from
    values (1, 7, 'bad'), (2, 8, '19') as t (n, v, d)
    order by n;

select lag(v, 0, 'bad') over (order by n) as offset_zero
from values (1, 7) as t (n, v);

select lag(v, 1, 'true') over (order by n) as boolean_default
from values (1, false) as t (n, v);

select lead(v, 1, 128) over (order by n) as narrow_default
from values (1, cast(0 as tinyint)) as t (n, v);

select lead(v, 1, d) over (order by n) as struct_default
from values (1, named_struct('i', 1l), named_struct('i', 3)) as t (n, v, d);

select lag(v, 1, d) over (order by n) as map_default
from values (1, map(1, 2l), map(3, 4)) as t (n, v, d);

select lead(v, 1, d) over (order by n) as instant_default
from values (1, timestamp '2001-01-01 01:02:03', date '2000-12-31') as t (n, v, d);

select lead(v, 1, 42) over (order by n rows between 1 following and 1 following) as matching_frame
from values (1, 7) as t (n, v);

select lag(v, 1, d) over (order by n) as fallback_value
from values (1, 'abc', make_interval(1)) as t (n, v, d);

select lead(v, 1, d) over (order by n) as interval_default
from values (1, interval '1' day, interval '1' month) as t (n, v, d);

select lead(v, 1, d) over (order by n) as missing_default
from values (1, 7) as t (n, v);

select lead(v, 1, interval '1' hour) over (order by n) as interval_field
from values (1, interval '1' day) as t (n, v);

select lag(v, 1, interval '2' day) over (order by n) as interval_field
from values (1, interval '1' day) as t (n, v);

select lag(v, 1, (select '13')) over (order by n) as scalar_default
from values (1, 7) as t (n, v);

select lead(v, 1, cast(rand(7) * 0 as string)) over (order by n) as volatile_default
from values (1, 3.14d) as t (n, v);

with window_values as (
    select lag(v, 1, d) over (order by n) as previous_value
    from values (1, 1l, 17) as t (n, v, d)
)
select * from window_values;

select lead(v, 1, d) over (order by n) as array_default
from values (1, array(1, cast(null as int)), array('7', '8')) as t (n, v, d);

select lag(v, 1, d) over (order by n) as map_default
from values (1, map(1, cast(null as int)), map(3, '7')) as t (n, v, d);

select lead(v, 1, d) over (order by n) as interval_days
from values (1, array(interval '2' day), array(interval '3' month)) as t (n, v, d);

select lag(v, 1, d) over (order by n) as interval_days
from values (1, array(interval '2' day), array(interval '3' day)) as t (n, v, d);

select lag(v, 1, d) over (order by n) as nested_interval
from values (1, map(1, array(interval '2' day)), map(3, array(interval '4' month))) as t (n, v, d);

select lead(v, 1, d) over (order by n) as different_field
from values (1, array(interval '1' hour), array(interval '2' minute)) as t (n, v, d);

select lag(v, 1, d) over (order by n) as calendar_default
from values (1, array(interval '1' hour), array(make_interval(1))) as t (n, v, d);

select lag(v, 1, d) over (order by n) as nested_field
from values (1, map(1, array(interval '1' hour)), map(2, array(interval '3' minute))) as t (n, v, d);

select lead(v, 1, d) over (order by n) as nested_hours
from values (1, map(1, array(interval '1' hour)), map(2, array(interval '3' hour))) as t (n, v, d);

select
    lag(v, 1, d) over (order by n) as previous_local,
    lead(v, 1, d) over (order by n) as next_local
from values (1, timestamp_ntz '2000-01-01', '2021-03-14 02:30:00+05:00') as t (n, v, d);

select
    lag(v, 1, d) over (order by n) as previous_instant,
    lead(v, 1, d) over (order by n) as next_instant
from values (1, timestamp '2000-01-01', '2021-03-14 02:30:00+00:00') as t (n, v, d);
