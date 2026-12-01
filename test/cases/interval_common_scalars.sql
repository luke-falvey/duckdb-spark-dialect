-- @matrix spark.sql.ansi.enabled=false,true

select case when true then interval '1' day else 'abc' end as r;

select coalesce(interval '1' month, 'abc') as r;

select array('abc', interval '1' month) as r;

select 'abc' in (interval '1' month, interval '1' month) as r;

select typeof(coalesce(null, interval '1' month)) as r;

select array(1, interval '1' month) as r;

select coalesce(date '2020-01-01', interval '1' month) as r;
