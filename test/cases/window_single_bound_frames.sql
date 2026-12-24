-- @matrix spark.sql.ansi.enabled=false,true
-- a frame with one bound is BETWEEN that bound AND CURRENT ROW; a bound after the current row is an empty frame
select x, count(x) over (order by x rows 1 following) as c from values (1), (2), (3) as t(x) order by x;

select x, sum(x) over (order by x rows 2 following) as s from values (1), (2), (3) as t(x) order by x;

select x, count(*) over (order by x rows unbounded following) as c from values (1), (2), (3) as t(x) order by x;

select x, count(x) over (order by x range 1 following) as c from values (1), (2), (3) as t(x) order by x;

select x, collect_list(x) over (order by x rows 1 following) as l from values (1), (2), (3) as t(x) order by x;

select x, count(x) over (order by x rows 1 preceding) as c from values (1), (2), (3) as t(x) order by x;

select x, count(x) over (order by x rows current row) as c from values (1), (2), (3) as t(x) order by x;

select x, first_value(x) over (order by x rows 1 following) as f from values (1), (2), (3) as t(x) order by x;

-- the generated column names
select count(x) over (order by x rows 1 following), sum(x) over (order by x range 1 following) from values (1), (2), (3) as t(x);

select count(x) over (order by x rows 0 following), count(x) over (order by x range 0 following) from values (1), (2), (2) as t(x);

select count(x) over (order by x rows between unbounded following and 1 following) from values (1), (2), (3) as t(x);

select count(x) over (order by x range unbounded following) from values (1), (2), (3) as t(x);

select ts, count(*) over (order by ts range interval 1 day following) as c from values (timestamp'2020-01-01 00:00:00'), (timestamp'2020-01-02 00:00:00') as t(ts) order by ts;

select ts, count(*) over (order by ts range interval 0 day following) as c from values (timestamp'2020-01-01 00:00:00'), (timestamp'2020-01-01 00:00:00'), (timestamp'2020-01-02 00:00:00') as t(ts) order by ts;

select d, count(*) over (order by d range 1 following) as c from values (date'2020-01-01'), (date'2020-01-02') as t(d) order by d;

select count(x) over (order by x rows between unbounded following and -1 following) from values (1), (2) as t(x);

select count(x) over (order by x rows between unbounded following and x + 1 following) from values (1), (2) as t(x);

select count(x) over (order by x rows between unbounded following and unbounded preceding) from values (1), (2) as t(x);

select count(x) over (order by x rows `unbounded` following) from values (1, 1), (2, 2) as t(x, `unbounded`);

select x, count(x) over (order by x rows between 2 following and 3 following) as c from values (1), (2), (3), (4), (5) as t(x) order by x;

create or replace temporary view single_bound_frame_view as select x, count(x) over (order by x rows 1 following) as c from values (1), (2), (3) as t(x);

select * from single_bound_frame_view order by x;
