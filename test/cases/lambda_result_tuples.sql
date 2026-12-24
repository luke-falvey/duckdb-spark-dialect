-- @matrix spark.sql.ansi.enabled=false,true
select zip_with(array(1, 2), array('a'), (x, y) -> (y, x)) as pairs;

select zip_with(array(2), array(5), (x, y) -> (y + x, y, 42)) as triples;

select
    zip_with(array(2), array(5), (x, y) -> (y + x, x))[0].col1 as total,
    zip_with(array(2), array(5), (x, y) -> (y + x, x))[0].x as original;

select zip_with(array(2), array(5), (x, y) -> (y, x)) as pairs
from values (99) as source (x);

select transform(array(1), x -> (x, x + 1)) as pairs;

select zip_with(array(2), array(5), (x, y) -> (x, y) in ((2, 5), (3, 6))) as matched;

select (1, 2) in ((1, 2), (3, 4)) as matched;

select zip_with(array(2), array(5), (x, y) -> (x + y)) as totals;

select zip_with(array(2), array(5), (x, y) -> named_struct('first', y, 'second', x)) as pairs;

select transform(array(9), x -> zip_with(array(x), array(5), (y, x) -> (x, y))) as nested;

select size(zip_with(array(2), array(5), (x, y) -> (x, x))) as pair_count;

select zip_with(array(2), array(5), (x, y) -> ((y, x))) as grouped;

select transform(array(map('a', 7)), x -> (x['a'], 2)) as map_pairs;

select transform(array(map('a', 7)), x -> (x['a'], 2))[0].a as found;

select transform(array(named_struct('a', 8)), x -> (x['a'], 2)) as struct_pairs;

select transform(array(named_struct('a', 8)), x -> (x['a'], 2))[0].a as found;

select transform(array(named_struct(r"a'b", 9)), x -> ((x).`a'b`, 2)) as quoted_pairs;

select transform(array(named_struct(r"a'b", 9)), x -> ((x).`a'b`, 2))[0].`a'b` as found;

select zip_with(array(map('a', 7)), array('a'), (x, y) -> (x[y], y)) as dynamic_pairs;

select zip_with(array(map('a', 7)), array('a'), (x, y) -> (x[y], y))[0].col1 as found;

select transform(array(array(7)), x -> (x[0], 2)) as indexed_pairs;
