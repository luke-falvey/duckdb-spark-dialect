-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- Structs are merged to a common type by position only where the field names match (findTypeForComplex): elsewhere
-- DATA_DIFF_TYPES and friends, never a field silently NULL; IN and UNION ALL match by position (equalsStructurally);
-- aggregate / reduce reinterpret the merge lambda's row under the accumulator's names

select array((id, 1), (0, 1)) as a from range(2);

select array(named_struct('a', 1), named_struct('b', 2)) as a;

select coalesce(named_struct('a', 1), named_struct('b', 2)) as c;

select case when id > 0 then named_struct('a', 1) else named_struct('b', 2) end as c from range(2);

select named_struct('a', 1) in (named_struct('b', 1)) as i;

select v from (select named_struct('a', 1) as v union all select named_struct('b', 2) as v);

select array_union(array(named_struct('a', 1)), array(named_struct('b', 2))) as u;

select concat(array(named_struct('a', 1)), array(named_struct('b', 2))) as c;

select map(1, named_struct('a', 1), 2, named_struct('b', 2)) as m;

select array(named_struct('a', 1), named_struct('A', 2)) as a, array(named_struct('a', 1), named_struct('a', 2L)) as b;

select aggregate(array(1, 2, 3), (0 as sum, 0 as n), (acc, x) -> (acc.sum + x, acc.n + 1), acc -> acc.sum / acc.n) as a;

select aggregate(array(1, 2, 3), (0 as sum, 0 as n), (acc, x) -> (acc.sum + x, acc.n + 1)) as a;

select reduce(array(1, 2), (0 as a, 0 as b), (acc, x) -> (acc.a + x, acc.b + 1)) as r;

select aggregate(array(1, 2, 3), (0 as sum, 0 as n), (acc, x) -> named_struct('n', acc.n + 1, 'sum', acc.sum + x)) as a;

select count(*) filter (where date_format(d, 'yyyy') = '2020') as c from values (date'2020-01-01'), (date'2021-01-01') as t (d);

select sum(x) filter (where current_date() > date'2000-01-01') as s from values (1), (2) as t (x);

select cast('bad' as int) as x where false;

select count(*) as c from (select x + 1 as y from (select cast('bad' as int) as x));

select * from (select cast('bad' as int) as x limit 0);

select if(false, cast('bad' as int), 1) as x;
