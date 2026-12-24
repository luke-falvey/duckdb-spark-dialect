-- @matrix spark.sql.ansi.enabled=false,true
-- Spark's OptimizeOneRowRelationSubquery: a scalar subquery over a one-row projection is inlined into the
-- expression that uses it (lazy evaluation, per-row non-determinism, outer references), while the analyzer
-- still types it as a subquery (neither a literal nor foldable)
select typeof((select 1) * 1.5) as from_subquery, typeof(1 * 1.5) as from_literal;

select id, (select id + 1) as next from range(3) order by id;

select id, if(id > 5, (select raise_error('unused')), id) as kept from range(3) order by id;

select coalesce(1, (select raise_error('unused'))) as first_value;

select count(distinct r) as distinct_values from (select (select rand()) as r from range(64)) as t;

select count(distinct r) as distinct_values
from (select (select q.r from (select rand() as r) as q) as r from range(64)) as t;

select elt(2, 'a', (select v from (select 'b' as v) as q)) as through_from;

select elt(1, 'a', (select v from (select raise_error('unused') as v) as q)) as unused_through_from;

select elt(1, 'a', (select raise_error('evaluated') where true)) as filtered_subquery;

select transform(array(1, 2), x -> x + (select max(id) from range(3))) as plus_max;

select filter(array(1, 2, 3, 4), x -> x % (select 2) = 0) as even;

-- @set spark.sql.optimizer.optimizeOneRowRelationSubquery=false
select elt(1, 'a', (select raise_error('evaluated'))) as not_inlined;

-- @set spark.sql.optimizer.optimizeOneRowRelationSubquery=false
select count(distinct r) as distinct_values from (select (select rand()) as r from range(64)) as t;

-- NullPropagation: a NULL-intolerant expression with a NULL literal operand never runs its other operands
select cast(null as int) + (select id from range(2)) as folded;

select (select cast(null as int)) * (select id from range(2)) as folded_inlined;

select 1 + (select id from range(2)) as multirow;

select (select cast(null as int) from (select 1) as q where true) + (select id from range(2)) as not_a_literal;
