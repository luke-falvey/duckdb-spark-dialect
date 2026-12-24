-- @matrix spark.sql.ansi.enabled=false,true
select
    element_at(array('a', 'b'), cast(1 as tinyint)) as first_item,
    try_element_at(array('a', 'b'), cast(-1 as smallint)) as last_item,
    element_at(array('a'), cast(null as int)) as null_item,
    try_element_at(array('a'), 2) as missing_item;

select element_at(array(1), null);

select try_element_at(array(1), '1');

select element_at(array(1), cast(1 as bigint)) where false;

select try_element_at(array(1), x) from values (1.0D), (null) as t(x);

select element_at(array(1), cast('bad' as int));

select try_element_at(array(1), cast('bad' as int));

select element_at(cast(null as array<int>), 0);

select try_element_at(array(1), 0);

select element_at(array(1), -2);

select try_element_at(named_struct('a', 1), 1);

select element_at(map('1', 'a'), 1);

select try_element_at(map(1, 'a'), '1');

select
    element_at(map(1, 'a'), 4294967297L) as wide_miss,
    try_element_at(map(1, 'a'), 1L) as wide_hit,
    element_at(map(1, 'a'), 1.4D) as fractional_miss,
    element_at(map(1, 'a'), null) as null_key;

select element_at(map(array(1), 'a'), array(1L));

select try_element_at(null, 1);

select element_at(map(named_struct('a', 1), 'v'), named_struct('a', 1L));

select element_at(map(named_struct('a', 1), 'v'), named_struct('b', 1));

select try_element_at(map(), 1);

select element_at(map(cast(1 as decimal(12, 2)), 'v'), 1);

select element_at(map(cast(1 as decimal(5, 2)), 'v'), 1);

select element_at(map(16777216, 'first', 16777217, 'second'), cast(16777216 as float));
