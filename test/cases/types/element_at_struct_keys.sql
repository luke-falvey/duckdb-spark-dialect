-- @config spark.sql.ansi.enabled=true
-- @matrix spark.sql.caseSensitive=false,true
select element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1L));

select try_element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1L));

select
    element_at(map(named_struct('a', 1), 'v'), named_struct('a', 1L)) as item,
    try_element_at(map(named_struct('a', 1), 'v'), named_struct('a', 1L)) as try_item;

select element_at(map(named_struct('a', 1), 'v'), named_struct('A', 1));

select element_at(map(named_struct('é', 1), 'v'), named_struct('É', 1L));

select try_element_at(map(named_struct('é', 1), 'v'), named_struct('É', 1L));

select element_at(map(named_struct('ß', 1), 'v'), named_struct('SS', 1L));

select try_element_at(map(named_struct('ı', 1), 'v'), named_struct('I', 1L));

select element_at(map(named_struct('𐐀', 1), 'v'), named_struct('𐐨', 1L));

select element_at(map(named_struct('𐕰', 1), 'v'), named_struct('𐖗', 1L));

select try_element_at(map(named_struct('Ꟁ', 1), 'v'), named_struct('ꟁ', 1L));
