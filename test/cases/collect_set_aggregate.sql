-- collect_set as an aggregate: DISTINCT, FILTER and OVER with frames; elements are compared like Spark's
-- (a CalendarInterval by its components). sort_array: Spark's element order is its hash set's.
select k, sort_array(collect_set(v)) as kept
from values (1, 'b'), (1, 'a'), (2, 'a'), (1, 'b'), (2, null) as t (k, v)
group by k order by k;

select k, sort_array(collect_set(distinct v) filter (where v > 1)) as kept
from values (1, 1), (1, 2), (1, 2), (2, 1), (1, 3) as t (k, v)
group by k order by k;

select v, sort_array(collect_set(v) over (order by v)) as running
from values (3), (1), (1), (2), (null) as t (v)
order by v;

select v, sort_array(collect_set(v) over (order by v rows between 1 preceding and current row)) as sliding
from values (3), (1), (2), (5) as t (v)
order by v;

select size(collect_set(v)) as n
from values (make_interval(0, 1)), (make_interval(0, 0, 0, 30)), (make_interval(0, 1)) as t (v);

select size(collect_set(array(v, v))) as n
from values (make_interval(0, 1)), (make_interval(0, 0, 0, 30)) as t (v);

select sort_array(collect_set(s)) as structs
from values (named_struct('a', 1, 'b', cast(null as string))), (named_struct('a', 1, 'b', cast(null as string)))
    as t (s);

select k, sort_array(collect_set(v)) as kept
from values (1, 1) as t (k, v)
where false
group by k;

select sort_array(collect_set(v)) as kept from values (1) as t (v) where false;
