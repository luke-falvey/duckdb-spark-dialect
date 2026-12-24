-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- HyperLogLog++ (HyperLogLogPlusPlus.scala) over XxHash64 with seed 42: the estimate is the same for any partitioning

select approx_count_distinct(id) as n from range(0, 100000);

select approx_count_distinct(id, 0.01) as n from range(0, 100000);

select approx_count_distinct(id, 0.39) as n from range(0, 100000);

select approx_count_distinct(id, 0.02D) as n from range(0, 100000);

select approx_count_distinct(id, 1e-1) as n from range(0, 50000);

select approx_count_distinct(id) as n from range(0, 100);

select approx_count_distinct(id) as n from range(0, 5);

select approx_count_distinct(cast(id as int)) as n from range(0, 20000);

select approx_count_distinct(cast(id % 300 as smallint)) as n from range(0, 20000);

select approx_count_distinct(cast(id % 100 as tinyint)) as n from range(0, 20000);

select approx_count_distinct(concat('s', id * 31 % 99991)) as n from range(0, 100000);

select approx_count_distinct(cast(concat('s', id) as binary)) as n from range(0, 30000);

select approx_count_distinct(repeat(cast(id as string), 7)) as n from range(0, 30000);

select approx_count_distinct(id / 3.0D) as n from range(0, 60000);

select approx_count_distinct(cast(id / 3.0 as float)) as n from range(0, 60000);

select approx_count_distinct(v) as n from values (0.0D), (-0.0D), (double('NaN')), (-double('NaN')), (null) as t (v);

select approx_count_distinct(v) as n from values (0.0F), (-0.0F), (float('NaN')), (null) as t (v);

select approx_count_distinct(cast(id % 5000 as decimal(30, 2))) as n from range(0, 50000);

select approx_count_distinct(cast(id % 5000 as decimal(10, 2))) as n from range(0, 50000);

select approx_count_distinct(cast(-id as decimal(38, 0)) * 12345678901234567) as n from range(0, 20000);

select approx_count_distinct(date_add(date'2000-01-01', cast(id % 40000 as int))) as n from range(0, 100000);

select approx_count_distinct(timestamp'2020-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id)) as n from range(0, 30000);

select approx_count_distinct(named_struct('a', id % 300, 'b', cast(id % 7 as float))) as n from range(0, 30000);

select approx_count_distinct(array(id % 1000, null)) as n from range(0, 30000);

select approx_count_distinct(map(id % 500, 'x')) as n from range(0, 30000);

select approx_count_distinct(id % 2 = 0) as n from range(0, 1000);

select approx_count_distinct(make_interval(0, 0, 0, cast(id % 400 as int), 0, 0, 0)) as n from range(0, 3000);

select approx_count_distinct(null) as n;

select approx_count_distinct(v) as n from values (cast(null as int)) as t (v);

select approx_count_distinct(v) as n from values (1) as t (v) where false;

select approx_count_distinct(distinct id % 1000) as n from range(0, 30000);

select approx_count_distinct(id) filter (where id % 3 = 0) as n from range(0, 30000);

select id % 4 as g, approx_count_distinct(id) as n from range(0, 30000) group by id % 4 order by g;

select id, approx_count_distinct(id) over (order by id rows 1 preceding) as n from range(0, 4) order by id;

select approx_count_distinct(id, 0.1 + 0.0) as n from range(0, 10);

select approx_count_distinct(id, 1) as n from range(0, 10);

select approx_count_distinct(id, 0.05F) as n from range(0, 10);

select approx_count_distinct(id, null) as n from range(0, 10);

select approx_count_distinct(id, 0.4) as n from range(0, 10);

select approx_count_distinct(id, -0.05) as n from range(0, 10);

select approx_count_distinct(id, id / 100.0) as n from range(0, 10);

select typeof(approx_count_distinct(id)) as t from range(0, 10);

select approx_count_distinct(id, cast('0.05' as double)) as n from range(0, 10);

select approx_count_distinct(id, double('0.05')) as n from range(0, 10);

select approx_count_distinct(id, cast('0.05' as decimal(3, 2))) as n from range(0, 10);

select approx_count_distinct(id, .05) as n from range(0, 1000);

select approx_count_distinct(id, 5e-2) as n from range(0, 1000);

select approx_count_distinct(id, 0.05BD) as n from range(0, 1000);

select approx_count_distinct(id, id) over () as n from range(0, 3);

select approx_count_distinct(id, id / 10.0) filter (where id > 0) as n from range(0, 3);

select (select approx_count_distinct(id, 0.1 * 1) from range(0, 3)) as n;

select max(n) as n from (select approx_count_distinct(id % 977) over (order by id rows between 100 preceding and current row) as n from range(0, 20000));

select sum(n) as n from (select approx_count_distinct(id % 50, 0.2) over (partition by id % 7 order by id) as n from range(0, 3000));

select approx_count_distinct(42) as n from range(0, 5000);

select approx_count_distinct('x') as n from range(0, 5000);

select approx_count_distinct(id) filter (where id > 1), approx_count_distinct(id, 0.1) from range(0, 30);

select approx_count_distinct(id, 0.1) filter (where id > 1) from range(0, 30);
