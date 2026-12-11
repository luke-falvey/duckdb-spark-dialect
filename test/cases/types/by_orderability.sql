-- @matrix spark.sql.ansi.enabled=false,true
select max_by(1, make_interval(1, 2));

select min_by(1, array(make_interval(1)));

select min_by('x', map(1, 2));

select max_by(1, k) filter (where false)
from values (array(map(1, 'a'))) as inputs (k);

select min_by(1, k) over ()
from values (cast(null as struct<a: array<map <string, int>>>)) as inputs (k);

select max_by(1, cast(null as map <int, int>))
where false;

select max_by(1, make_interval(1, 2)) over ();

select max_by(1, k) over (partition by g)
from values (1, map(1, 2)) as inputs (g, k)
where false;

select min_by(1, k) over ()
from values (cast(null as map <int, int>)) as inputs (k);

select min_by(null, array(make_interval(1))) over ();

select max_by(null, map(1, 2));

select min_by('x', null);

select max_by(1, k) over ()
from values (null) as inputs (k);

select
    min_by('x', cast(null as int)) as minimum,
    max_by(1, cast(null as array<int>)) over () as maximum;

select
    min_by(map('n', n), k) as first_map,
    max_by(named_struct('m', map('n', n)), k) filter (where n < 3) as last_row
from values (1, array(1)), (2, array(2)), (3, array(3)) as inputs (n, k);

select
    min_by(v, k) as minimum,
    max_by(v, k) as maximum
from values ('skip', cast(null as int)), (null, 1), ('z', 2) as inputs (v, k);

select
    typeof(max_by(null, 1)) as payload_type,
    typeof(min_by(make_interval(1), interval '1' month)) as calendar_payload,
    max_by(1, interval '1' day) as day_key;

select
    min_by(v, interval '1' month) over () as year_month_key,
    max_by(v, interval '1' second) over () as day_time_key
from values (map(1, 2)) as inputs (v);

select max_by(v, k) filter (where v > 0)
from values (1, 2) as inputs (v, k);
