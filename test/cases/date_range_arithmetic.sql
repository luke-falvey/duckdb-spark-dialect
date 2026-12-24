-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- Spark's DATE is the full INT range of days and prints LocalDate's text (+YYYY beyond 9999, a year 0, -YYYY before);
-- DateAdd / DateSub add the days as a plain Int, which wraps

select cast(date_add(date'9999-12-31', 1000000) as string) as a, year(date_add(date'9999-12-31', 1000000)) as y;

select cast(date_add(date'2000-01-01', 2147483647) as string) as a;

select cast(date_sub(date'2000-01-01', 2147483647) as string) as a;

select cast(date_sub(date'0001-01-01', 1) as string) as a, cast(date_sub(date'0001-01-01', 366) as string) as b;

select cast(dateadd(date'9999-12-31', 1) as string) as a;

select cast(add_months(date'9999-12-31', 1) as string) as a;

select cast(make_date(10000, 1, 1) as string) as a, cast(make_date(-5000, 1, 1) as string) as b, cast(make_date(0, 6, 15) as string) as c;

select datediff(date_add(date'9999-12-31', 1000000), date'9999-12-31') as d;

select cast(date_add(d, n) as string) as a from values (date'2020-02-28', 1), (date'2020-02-28', -59), (cast(null as date), 1), (date'2020-01-01', cast(null as int)) as t (d, n);
