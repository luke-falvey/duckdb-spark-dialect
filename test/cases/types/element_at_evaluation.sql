-- @matrix spark.sql.ansi.enabled=false,true
select
    element_at(a, cast(k as int)) as item,
    try_element_at(a, cast(k as int)) as try_item
from values (cast(null as array<int>), 'bad'), (array(3), '1') as t(a, k);

select element_at(array(3), cast('bad' as int));

select try_element_at(array(3), cast('bad' as int));

select
    element_at(m, cast(k as int)) as item,
    try_element_at(m, cast(k as int)) as try_item
from values (cast(null as map<int,string>), 'bad'), (map(1, 'v'), '1') as t(m, k);

select element_at(map(1, 'v'), cast('bad' as int));

select try_element_at(map(1, 'v'), cast('bad' as int));

select element_at(map(1, 'v'), raise_error('synthetic'));

select try_element_at(map(1, 'v'), raise_error('synthetic'));

select
    element_at(cast(null as map<int,string>), raise_error('synthetic')) as item,
    try_element_at(cast(null as map<int,string>), raise_error('synthetic')) as try_item;

select
    element_at(if(rand() < 0.5, array(1), array(1, 2)), cast(k as int)) as item,
    try_element_at(if(rand() < 0.5, map(1, 1), map(1, 1, 2, 2)), cast(k as int)) as try_item
from values ('1'), ('1') as t(k);

with
items as (
    select element_at(array(monotonically_increasing_id()), 1) as item
    from range(0, 8192, 1, 1)
)
select max(item) - min(item) + 1 = count(*) as contiguous_ids
from items;

with
items as (
    select try_element_at(map(1, monotonically_increasing_id()), 1) as item
    from range(0, 8192, 1, 1)
)
select max(item) - min(item) + 1 = count(*) as contiguous_ids
from items;
