-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- PushProjectionThroughUnion: typeof over a UNION ALL is evaluated in each input (each input's struct field names)
-- @unordered

select typeof(v) as t, v from (select named_struct('a', 1, 'b', 'x') as v union all select named_struct('x', 1, 'y', 'x') as v);

select concat(typeof(v), '!') as t, v from (select named_struct('a', 1) as v union all select named_struct('x', 2) as v union all select named_struct('q', 3) as v);

select typeof(v) as t from (select named_struct('a', 1) as v union all select named_struct('a', 2) as v);

select typeof(v) as t, count(*) as n from (select array(named_struct('a', 1)) as v union all select array(named_struct('b', 2)) as v) group by typeof(v);

select typeof(v) as t from (select named_struct('a', 1) as v union all select named_struct('x', 2) as v) where v.a > 0;
