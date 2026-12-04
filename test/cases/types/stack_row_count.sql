-- @matrix spark.sql.ansi.enabled=false,true
-- @strict_error_class
-- noqa: disable=LT08
select stack(coalesce(2, 2), 1, 2, 3);

with
generated as (
    select stack(coalesce(null, 2, 1), 11, 'first', 22)
)
select
    col1,
    col0
from generated
order by col0;

select stack(coalesce(0, -0.5), 1);

select stack(coalesce(+0.5, 2), 1);

select stack(coalesce(2, -0.5BD), 1);

select stack(coalesce(0, -0.5F), 1);

select stack(coalesce(2, +0.5D), 1);

select stack(coalesce(+2Y, 1), 11, 12);

select stack(coalesce(+2, -1), 11, 12);

select stack(coalesce(2, -cast(rand() as int)), 1);

select stack(coalesce(3, 1), 7);

select stack(2, 10, 20, 30);

select stack(coalesce(0, 2), 1, 'x');

select stack(coalesce(null, null), 1);

select stack(coalesce(2147483648, 2), 1);

select stack(ifnull(2, 2), 1);

select stack(coalesce(2, ifnull(1, 1)), 1);

select stack(coalesce(2, cast(rand() as int)), 1);

select stack(coalesce(2, x), 1)
from values (1) as t (x);

select stack((select 2), 1);

select stack(coalesce(2, 2));

with
generated as (
    select stack(coalesce(2, null), x, 'a', x, 'b') as (n, tag)
    from values (11), (12) as t (x)
)
select
    tag,
    n
from generated
order by n, tag;

select stack(coalesce(2, 2), 1, 'x');

select stack(coalesce(-1, 2), 1, 'x');

select stack(coalesce(2, 2147483648), 1);

select stack(coalesce(3, null), null, 2);

select stack(coalesce(2Y, 1), 1, 'a', 2);

select stack(coalesce(2, -2147483648), 11, 12);

select stack(coalesce(0, 1L), 1);

select stack(coalesce(0, 1.5), 1);

select stack(coalesce(cast(null as int), null), 1);

select stack(coalesce(-2147483648, 2), 1);

select stack(coalesce(null, 2S, 1), 11, 12);

select stack(coalesce(2Y, 1S), 1);

select stack(coalesce(cast(null as int), 2Y), 11, 12);

select stack(coalesce(-2Y, 1), 1);

select stack(coalesce(2Y, ifnull(1, 1)), 1);

select stack(coalesce(1L, 0), 1);

with
generated as (
    select stack(coalesce(2Y, 1), 11, 'first', 22)
)
select
    col1,
    col0
from generated
order by col0;
