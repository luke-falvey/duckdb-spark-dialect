-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- HistogramNumeric's NumericHistogram over one partition (range(..., 1)), values in order: bins merged by the closest
-- pair, ties broken by java.util.Random(31183)

select histogram_numeric(id, 3) as h from range(0, 10, 1, 1);

select histogram_numeric(id, 5) as h from range(0, 100, 1, 1);

select histogram_numeric(id % 7 + id / 10.0, 4) as h from range(0, 50, 1, 1);

select histogram_numeric(cast(id as int) * 3 % 17, 4) as h from range(0, 40, 1, 1);

select histogram_numeric(cast(id as double) / 3, 6) as h from range(0, 200, 1, 1);

select histogram_numeric(cast(id as float) / 7, 3) as h from range(0, 30, 1, 1);

select histogram_numeric(cast(id as tinyint), 2) as h from range(0, 9, 1, 1);

select histogram_numeric(cast(id as smallint) * 11 % 23, 3) as h from range(0, 30, 1, 1);

select histogram_numeric(cast(id as decimal(3, 0)) - 7, 2) as h from range(0, 5, 1, 1);

select histogram_numeric(cast(id as decimal(6, 2)) / 3, 4) as h from range(0, 25, 1, 1);

select histogram_numeric(date_add(date'2020-01-01', cast(id * 5 % 31 as int)), 3) as h from range(0, 20, 1, 1);

select histogram_numeric(timestamp'2020-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id * 7 % 13), 3) as h from range(0, 20, 1, 1);

select histogram_numeric(make_ym_interval(0, cast(id * 5 % 19 as int)), 3) as h from range(0, 20, 1, 1);

select histogram_numeric(make_dt_interval(0, 0, 0, id * 1.5), 3) as h from range(0, 20, 1, 1);

select histogram_numeric(id, 2) as h from range(0, 1, 1, 1);

select histogram_numeric(id, 4) as h from range(0, 0, 1, 1);

select id % 2 as g, histogram_numeric(id, 3) as h from range(0, 40, 1, 1) group by id % 2 order by g;

select histogram_numeric(id, 3) filter (where id > 10) from (select explode(sequence(0, 29)) as id);

select histogram_numeric(cast(id as double), 2) filter (where id % 3 = 0) from (select explode(sequence(0, 19)) as id);
