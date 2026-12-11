-- @matrix spark.sql.ansi.enabled=false,true
select map_contains_key(map(1, 'a', 2, 'b'), 'a') as found;

select map_contains_key(map(1, 'a', 2, 'b'), '2024-01-01') as found;

select map_contains_key(map(1, 'a'), '1') as found;

select element_at(map(1, 'a'), '1') as item;

select map(1, 'a')['1'] as item;

select
    map_contains_key(map(1, cast(null as string)), 1L) as present,
    map_contains_key(map(1, 'a'), 1.5D) as absent,
    element_at(map(1, 'a'), 1L) as item;

select
    map_contains_key(cast(null as map<int,string>), 1) as null_map,
    map_contains_key(map(1, 'a'), cast(null as int)) as null_key,
    map_contains_key(cast(map() as map<int,string>), cast(null as int)) as empty_map;

select map_contains_key(map(1, 'a'), null) as found;

select
    map_contains_key(map(array(1), 'a'), (select array(1L))) as array_key,
    map_contains_key(map(named_struct('a', 1), 'b'), (select named_struct('a', 1))) as struct_key;

select map_contains_key(map(array(1), 'a'), (select array('1'))) as found;

select if(false, map_contains_key(map(1, 'a'), '1'), true) as found;

select if(false, map_contains_key(map(1, 'a'), cast('bad' as int)), true) as found;

select
    map_contains_key(map(1, 'a'), (select 1)) as found,
    element_at(map(1, 'a'), (select 1)) as item,
    map(1, 'a')[(select 1)] as indexed;

select map_contains_key(map(array(interval 0 day), 1), array(interval 0 month)) as found;

select if(false, map_contains_key(map(named_struct('i', interval 0 month), 1), named_struct('i', interval 0 day)),
          true) as found;

select map_contains_key(cast(null as map<array<interval day>,int>), (select array(interval 0 year))) as found;

select
    map_contains_key(map(array(interval 1 day), 1), (select array(interval 24 hour))) as days,
    map_contains_key(map(named_struct('i', interval 1 year), 1), named_struct('i', interval 12 month)) as months;

select
    map_contains_key(map(16777216, 'a', 16777217, 'b'), cast(16777216 as float)) as collision,
    map_contains_key(map(16777217, 'b'), cast(16777216 as float)) as rounded,
    map_contains_key(map(16777216, 'a', 16777217, 'b'), (select cast(16777218 as float))) as absent;

select
    map_contains_key(map(array(16777217), 'b'), (select array(cast(16777216 as float)))) as rounded;

select map_contains_key(map(named_struct('a', 1L), 'b'), (select named_struct('a', 1))) as widened;

select map_contains_key(m, cast(k as float)) as found
from values
    (map(16777216, 'a', 16777217, 'b'), '16777216'),
    (map(16777216, 'a', 16777217, 'b'), null),
    (cast(null as map<int,string>), 'bad') as t(m, k);

select map_contains_key(map(16777216, 'a', 16777217, 'b'), cast('bad' as float)) as found;

select if(false, map_contains_key(map(16777216, 'a', 16777217, 'b'), cast('bad' as float)), true) as found;

select
    map_contains_key(map(array(interval 1 day), 'd'), (select array(interval 1 day))) as days,
    map_contains_key(map(named_struct('i', interval 12 month), 'm'), named_struct('i', interval 12 month)) as months;

select map_contains_key(map(1, 'a', 1, 'b'), 1) as duplicate_input;

select map_contains_key(if(rand() >= 0, m, null), cast(k as int) + (select 0)) as found
from values
    (map(1, 'a'), '1'),
    (cast(null as map<int,string>), 'bad') as t(m, k);

select map_contains_key(map(cast(1 as decimal(38,0)), 1), cast(0 as decimal(38,38))) as found;

select map_contains_key(if(rand() >= 0, m, null), (select cast(t.k as int))) as found
from values
    (map(1, 'a'), '1'),
    (cast(null as map<int,string>), 'bad') as t(m, k);

select map_contains_key(map(cast(0 as decimal(38,38)), 1), cast(1 as decimal(38,0))) as found;

select map_contains_key(map(cast(1 as decimal(38,0)), 1), cast(null as decimal(38,38))) as found;

select map_contains_key(cast(null as map<decimal(38,0),int>), cast('bad' as decimal(38,38))) as found;

select map_contains_key(map(cast(1 as decimal(38,0)), 1), cast('bad' as decimal(38,38))) as found;

select map_contains_key(map(cast(0 as decimal(38,0)), 1), cast(0 as decimal(38,38))) as found;

select map_contains_key(map(1, 'a'), (select k from values (1), (2) as t(k))) as found;

select map_contains_key(map(cast(0 as tinyint), 1), cast(0 as decimal(38,36))) as found;

select map_contains_key(map(cast(0 as smallint), 1), cast(0 as decimal(38,34))) as found;

select map_contains_key(map(0, 1), cast(0 as decimal(38,38))) as found;

select map_contains_key(map(0L, 1), cast(0 as decimal(38,38))) as found;

select if(false, map_contains_key(map(0, 1), cast(0 as decimal(38,29))), true) as guarded;

select map_contains_key(map(0L, 1), cast(0 as decimal(38,19))) as found;

select
    map_contains_key(map(cast(0 as tinyint), 1), cast(0 as decimal(38,35))) as byte_key,
    map_contains_key(map(cast(0 as smallint), 1), cast(0 as decimal(38,33))) as short_key,
    map_contains_key(map(0, 1), cast(0 as decimal(38,28))) as int_key,
    map_contains_key(map(0L, 1), cast(0 as decimal(38,18))) as long_key;

select map_contains_key(map(1L, 'v'), cast(1 as decimal(3,2))) as widened;
