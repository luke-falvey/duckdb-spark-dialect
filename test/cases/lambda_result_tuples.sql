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
