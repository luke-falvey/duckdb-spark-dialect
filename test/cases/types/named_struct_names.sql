-- @matrix spark.sql.ansi.enabled=false,true
select named_struct('plain', 1) as s;

select to_json(named_struct(coalesce(null, 'z', 'x'), 1, coalesce('a', 'b'), 2)) as ordered;

with
records as (
    select named_struct(coalesce('Mixed.Name', 'unused'), x) as s
    from values (11), (12) as t(x)
)
select s.`Mixed.Name` as v from records order by v;

select named_struct(coalesce(coalesce(null, 'outer'), 'unused'), 1).outer as v;

select named_struct(ifnull('a', 'a'), 1) as s;

select named_struct(nvl('a', 'a'), 1) as s;

select named_struct(nvl2('a', 'b', 'c'), 1) as s;

select named_struct(nullif('a', 'b'), 1) as s;

select named_struct(null, 1) as s;

select named_struct(cast(null as string), 1) as s;

select named_struct(coalesce(null, null), 1) as s;

select named_struct(7, 1) as s;

select named_struct((select 'constant'), 1) as s;

select named_struct(x, 1) as s from values ('a') as t(x);

select named_struct(coalesce('first', x), 1) as s from values ('a') as t(x) where false;

select named_struct(coalesce('first', uuid()), 1) as s;

select named_struct(coalesce('first', ifnull('x', 'y')), 1) as s;

select named_struct(case when true then 'yes' else 'no' end, 2).yes as v;

select named_struct(if(false, 'no', 'yes'), 2).yes as v;

select named_struct(greatest('a', 'b'), 2).b as v;

select named_struct(array('left', 'right')[1], 2).right as v;

select named_struct(named_struct('k', 'field').k, 2).field as v;

select named_struct(coalesce(null, 'a'), cast('bad' as int)) as s;

select named_struct(coalesce('a', 1), 2) as s;

select named_struct(cast(null as string), 0, 7, 1) as s;

select named_struct(coalesce('a', missing), 1) as s;

select named_struct(ifnull('a', 'b'), missing) as s;

select named_struct(coalesce('first', (select 'unused')), 1) as s;

select named_struct(coalesce('x', 'y'), cast('bad' as int)) as s where false;

select named_struct(coalesce('x', 'y'), x) as s from values (null), (2) as t(x) order by x;

select named_struct(cast(null as string), 0, cast(cast('bad' as int) as string), 1) as s;

select named_struct(coalesce('x', 'y'), 1) filter (where true) as s;

select named_struct('x', 1 order by missing) as s;

select named_struct(distinct 'x', 1) as s;
