-- @matrix spark.sql.ansi.enabled=false,true
select elt(4294967297L, 'first', 'second') as wrapped;

select
    n,
    elt(n, 'first', 'second') as selected
from
    values (1.9D), (2.1D), (null) as indices (n)
    order by n asc;

select elt('bad', 'first') as malformed;

select elt('2', 'first', 'second') as parsed;

select elt(-1, raise_error('not selected')) as out_of_bounds;

select elt(null, raise_error('not selected')) as no_index;

select
    n,
    elt(
        n,
        if(n = 2, raise_error('wrong first'), 'a'),
        if(n = 1, raise_error('wrong second'), 'b')
    ) as selected
from
    values (1), (2), (null) as indices (n)
    order by n asc;

select elt(2, 'first', raise_error('selected')) as selected_error;

select elt(1, unhex('ff'), unhex('00')) as binary_value;

select
    elt(1, unhex('41'), null) as binary_and_void,
    elt(2, unhex('41'), cast(null as binary)) as binary_null,
    elt(1, null, null) as only_nulls,
    elt(2, unhex('41'), 23) as mixed_string;

-- @set spark.sql.function.eltOutputAsString=true
select elt(2, unhex('41'), unhex('42')) as binary_as_string;

select count(*) as valid_choices
from range(512)
where elt(if(rand() < 0.5, '1', '2'), 'ok', 'ok') = 'ok';

select count(*) as valid_choices
from range(512)
where coalesce(elt(if(rand() < 0.5, '1', null), 'ok'), 'ok') = 'ok';

select elt((select '2'), 'a', (select 'b')) as subquery_choice;

select elt(1, 'a', (select raise_error('not selected'))) as unused_subquery;

select elt(raise_error('index evaluated'), cast(null as binary))
    as evaluated_index;

select elt(9, (select raise_error('not selected'))) as invalid_subquery_index;

select elt(n, 'a', (select raise_error('not selected'))) as dynamic_subquery
from values (1), (null) as indices (n);

select count(distinct choice) as distinct_choices
from (select elt(1, (select rand())) as choice from range(64)) as sample_rows;

select elt(1, 'ok', (select id from range(2))) as unused_multirow;

-- @set spark.sql.optimizer.optimizeOneRowRelationSubquery=false
select count(distinct choice) as distinct_choices
from (select elt(1, (select rand())) as choice from range(64)) as sample_rows;

select elt(1, 'ok', (select raise_error('unused') from (select 1) as q))
    as unused_projection;

select
    elt(i, 'ok', (select raise_error('unused') from values (1) as q (n)))
        as unused_single_row
from values (1), (1) as indices (i);

select elt(2, 'ok', (select raise_error('selected') from (select 1) as q))
    as selected_projection;

select elt(2, 'ok', (select n from values (1), (2) as q (n))) as multirow;

select elt(1, 'ok', array(2)) as invalid_choice_type;

select
    elt(i, 'ok', (select raise_error('unused') from (select 1) as q))
        as unused_projection
from values (1), (1) as indices (i);

select elt(1, 'ok', (select raise_error('unused') from values (1) as q (n)))
    as unused_values;

select elt(1, cast(null as map<string, int>)) as typed_null_map;

select elt(null, 'unused', named_struct('n', 1)) as struct_with_null_index;

select elt(2, cast(array(1) as string), 'selected') as explicit_string;
