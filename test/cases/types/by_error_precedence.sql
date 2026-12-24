-- @matrix spark.sql.ansi.enabled=false,true
select max_by(1, map(1, 2)) filter (where 7);

select min_by(1, map(1, 2)) filter (where 7);

select max_by(1, map(1, 2)) filter (where false) over ();

select min_by(1, map(1, 2)) filter (where false) over ();

select max_by(distinct 1, map(1, 2)) over ();

select min_by(distinct 1, map(1, 2)) over ();

select max_by(1, 2) filter (where false) over ();

select min_by(1, 2) filter (where false) over ();

select max_by(distinct 1, 2) over ();

select min_by(distinct 1, 2) over ();

select max_by(1, map(1, 2)) filter (where 7) over ();

select min_by(1, 2) filter (where null);

select max_by(1, k) filter (where p)
from values (array(map(1, 2)), 7) as inputs (k, p);

select min_by(1, k) filter (where false) over ()
from values (array(map(1, 2))) as inputs (k);

select max_by(1, map(1, 2)) filter (where cast(raise_error('not evaluated') as int));

select min_by(1, k) filter (where p)
from values (1, true), (2, false) as inputs (k, p);
