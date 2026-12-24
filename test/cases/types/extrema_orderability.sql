-- @matrix spark.sql.ansi.enabled=false,true
select min(v)
from values (map('a', 1)), (map('b', 2)) as inputs (v);

select max(v) filter (where false)
from values (array(map('a', 1))) as inputs (v);

select min(v) over (partition by k)
from values (1, named_struct('m', map('a', 1))) as inputs (k, v);

select max(cast(null as map <string, int>));

select min(v)
from values (cast(null as struct<a: array<map <string, int>>>)) as inputs (v)
where false;

select
    typeof(min(null)) as min_type,
    min(null) as min_value,
    typeof(max(v)) as max_type,
    max(v) as max_value
from values (null) as inputs (v);

select
    min(v) as min_value,
    typeof(max(v)) as max_type,
    max(v) as max_value
from values (cast(null as array<int>)) as inputs (v);

select
    min(v) as least_array,
    max(v) filter (where k = 1) as filtered
from values (1, array(2)), (2, array(4)), (1, array(3)) as inputs (k, v);

select
    k,
    max(v) over (
        order by k rows between unbounded preceding and current row
    ) as running_max
from
    values (1, named_struct('n', 3)), (2, named_struct('n', 2)) as inputs (k, v)
    order by k;
