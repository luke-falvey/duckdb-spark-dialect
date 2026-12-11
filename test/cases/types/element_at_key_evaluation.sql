-- @config spark.sql.ansi.enabled=true
with inputs as (
    select
        map(named_struct('a', 1L, 'b', 1L), 'v', named_struct('a', 2L, 'b', 2L), 'v') as m
    from range(8192)
),
lookups as (
    select
        element_at(m, if(rand() < 0.5, named_struct('a', 1, 'b', 1), named_struct('a', 2, 'b', 2))) as item,
        try_element_at(m, if(rand() < 0.5, named_struct('a', 1, 'b', 1), named_struct('a', 2, 'b', 2))) as try_item
    from inputs
)
select
    count(item) as hits,
    count(try_item) as try_hits
from lookups;

select
    element_at(map(named_struct('a', 1L), 'v'), (select named_struct('a', 1))) as item,
    try_element_at(map(named_struct('a', 1L), 'v'), (select named_struct('a', 1))) as try_item;

select
    element_at(m, named_struct('a', cast(k as int))) as item,
    try_element_at(m, named_struct('a', cast(k as int))) as try_item
from values (cast(null as map<struct<a:bigint>,string>), 'bad'), (map(named_struct('a', 1L), 'v'), '1') as t(m, k);

select element_at(map(named_struct('a', 1L), 'v'), named_struct('a', cast('bad' as int)));

select try_element_at(map(named_struct('a', 1L), 'v'), named_struct('a', cast('bad' as int)));
