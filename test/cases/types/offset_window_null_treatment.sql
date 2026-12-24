-- @matrix spark.sql.ansi.enabled=false,true
select
    lag(v) ignore nulls over w as previous_value,
    lead(v) respect nulls over w as next_row,
    lag(v, 2, d) ignore nulls over w as previous_two,
    lead(v, -1, d) ignore nulls over w as backward_value,
    lag(v, 0, d) ignore nulls over w as current_value
from
    values
    (1, 1, null, 11),
    (1, 2, 20, 12),
    (1, 3, null, 13),
    (1, 4, 40, 14),
    (1, 5, null, 15),
    (1, 6, 60, 16),
    (2, 1, null, 21),
    (2, 2, null, 22)
        as t (p, n, v, d)
window w as (partition by p order by n desc)
order by p, n;

select
    lag(`ignore nulls`, 1, `respect nulls`) respect nulls over (order by n) as previous_row,
    lead(`ignore nulls`, 1, `respect nulls`) ignore nulls over (order by n) as next_value
from
    values (1, 5, 6), (2, null, 7), (3, 8, 9) as t (n, `ignore nulls`, `respect nulls`)  -- noqa: RF05
    order by n;

select lead(v, 1, d) ignore nulls over (order by n rows between 1 following and 1 following) as next_value
from
    values (1, 5, '7'), (2, null, '8'), (3, 6, '9') as t (n, v, d)
    order by n;

select lag(v, 1, cast(null as date)) respect nulls over (order by n)
from values (1, 2) as t (n, v);

select lag(v) ignore nulls over (order by n)
from values (1, 2) as t (n, v);

select lead(v) respect nulls over (order by n)
from values (1, 2) as t (n, v);

select lag(v) ignore nulls over (partition by n)
from values (1, 2) as t (n, v);

select lag(v, n) ignore nulls over (order by n)
from values (1, 2) as t (n, v);

select lead(v, cast(n as int), v) respect nulls over (order by n)
from values (1, 2) as t (n, v)
where false;

select lead(v, 1l) ignore nulls over (order by n)
from values (1, 2) as t (n, v);

select lag(v, cast(null as bigint), 7) respect nulls over (order by n)
from values (1, 2) as t (n, v);

select
    lead(v, 1 + 1, n) ignore nulls over w as forward_two,
    lag(v, cast('2' as int), n) respect nulls over w as backward_two,
    lag(v, 0) ignore nulls over w as current_row_value,
    lead(v, -1) respect nulls over w as previous_value
from
    values (1, 7), (2, null), (3, 5), (4, 3) as t (n, v)
window w as (order by n)
order by n;

select lead(v, true) respect nulls over (order by n)
from values (1, 2) as t (n, v);

select lag(v, null) ignore nulls over (order by n)
from values (1, 2) as t (n, v);

select lag(v, cast(null as int)) respect nulls over (order by n)
from values (1, 2) as t (n, v);

select lead(v, cast(null as int)) ignore nulls over (order by n)
from values (1, 2) as t (n, v)
where false;

select lag(v, cast('bad' as int)) ignore nulls over (order by n)
from values (1, 2) as t (n, v)
where false;

select lag(v, true) respect nulls over (order by n)
from values (1, 2) as t (n, v);
