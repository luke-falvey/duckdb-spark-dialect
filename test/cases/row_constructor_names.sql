-- Spark's row constructor (a, b, ...) is CreateStruct: the field names come from the written items (a column's
-- name, the key of x['k'] or (x).k), else col<i>
select (id, id + 1) as s from range(2) order by id;

select (1, 'a') as s;

select s.id, s.col2 from (select (id, id + 1) as s from range(1)) as t;

select (m['k'], s.a, a[0]) as s, ((s).a, 2) as t
from values (map('k', 1), named_struct('a', 2), array(3)) as t (m, s, a);

select transform(array(1), x -> (x, x * 2))[0].x as first_field;

select zip_with(array(1), array('a'), (x, y) -> ((y, x), x)) as nested;
