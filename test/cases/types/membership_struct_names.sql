-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.caseSensitive=false,true
select map_contains_key(map(named_struct('ä', 1), 'v'), named_struct('Ä', 1)) as found;

select if(false, map_contains_key(map(named_struct('ä', 1), 'v'), named_struct('Ä', 1)), true) as guarded;

select map_contains_key(map(array(named_struct('ä', 1)), 'v'), array(named_struct('Ä', 1))) as found;

select if(false, map_contains_key(map(named_struct('f', array(named_struct('ä', 1))), 'v'),
                                  named_struct('f', array(named_struct('Ä', 1)))), true) as guarded;

select map_contains_key(map(named_struct('ä', array(1)), 'v'), named_struct('ä', array(1L))) as widened;

select map_contains_key(map(array(1), 'v'), array(1L)) as widened;

select map_contains_key(map(named_struct('ä', 1), 'v'), named_struct('ä', 1)) as same_name;

select map_contains_key(map(named_struct('ä', 1), 'v'), named_struct('Ä', 2)) as absent;
