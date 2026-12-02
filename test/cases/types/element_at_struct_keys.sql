-- @config spark.sql.ansi.enabled=true
-- @matrix spark.sql.caseSensitive=false,true
select element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1L));

select try_element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1L));

select
    element_at(map(named_struct('a', 1), 'v'), named_struct('a', 1L)) as item,
    try_element_at(map(named_struct('a', 1), 'v'), named_struct('a', 1L)) as try_item;

select element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1));
