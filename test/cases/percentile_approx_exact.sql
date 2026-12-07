-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- ApproximatePercentile inside QuantileSummaries' exact range (2 * (n - 1) < accuracy): sorted[max(1, ceil(p * n))] of
-- the values as doubles, for any partitioning

select percentile_approx(id, 0.28) as v from range(1, 26);

select percentile_approx(id, 0.1) as v from range(1, 11);

select percentile_approx(id, 0.9) as v from range(1, 11);

select percentile_approx(id, array(0, 0.25, 0.5, 0.75, 1)) as v from range(0, 1001);

select approx_percentile(id, 0.5, 101) as v from range(0, 51);

select percentile_approx(id, 0.3, 100) as v from range(0, 40);

select percentile_approx(cast(id as int) * 3, 0.5) as v from range(0, 5000);

select percentile_approx(cast(id as tinyint), 0.5) as v from range(0, 100);

select percentile_approx(cast(id as smallint), 0.75) as v from range(0, 1000);

select percentile_approx(9007199254740993 + id * 2, 0.5) as v from range(0, 3);

select percentile_approx(cast(id as double) / 7, 0.33) as v from range(0, 999);

select percentile_approx(cast(id as float) / 3, 0.5) as v from range(0, 99);

select percentile_approx(cast(id as decimal(10, 2)) / 8, 0.5) as v from range(0, 101);

select percentile_approx(cast('12345678901234567890.1234567891' as decimal(30, 10)) + id, 0.5) as v from range(0, 3);

select percentile_approx(date_add(date'2020-01-01', cast(id as int)), 0.5) as v from range(0, 365);

select percentile_approx(timestamp'2020-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id * 1.5), 0.5) as v from range(0, 100);

select percentile_approx(make_ym_interval(0, cast(id as int)), 0.5) as v from range(0, 25);

select percentile_approx(make_dt_interval(0, 0, 0, id * 1.25), 0.5) as v from range(0, 25);

select percentile_approx(v, 0.5) as v from values ('1.5'), ('2.5'), ('10') as t (v);

select percentile_approx(v, 0.5) as v from values (cast(null as int)) as t (v);

select percentile_approx(v, array()) as v from values (1) as t (v);

select percentile_approx(id, 0.5) filter (where id % 2 = 0) as v from range(0, 100);

select id % 3 as g, percentile_approx(id, 0.5) as v from range(0, 300) group by id % 3 order by g;

select id, percentile_approx(id, 0.5) over (order by id rows between 2 preceding and current row) as v from range(0, 6) order by id;

select percentile_approx(id, 0.5, 1) as v from range(0, 3);

select percentile_approx(id, 1.5) as v from range(0, 3);

select percentile_approx(id, 0.5) filter (where id > 10) from range(0, 30);

select percentile(id, 0.5) filter (where id > 1), median(id) filter (where id > 1) from range(0, 30);
