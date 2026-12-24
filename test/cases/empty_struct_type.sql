-- STRUCT<> (Spark's complexDataType STRUCT NEQ): the struct without fields, DuckDB's STRUCT of no children
-- (Spark cannot collect a non-NULL empty struct: `SELECT struct()` is an internal AssertionError in its serializer)

select typeof(cast(null as struct<>)), typeof(cast(null as array<struct<>>)), typeof(cast(null as map<string, struct<>>));

select typeof(cast(null as struct<a: struct<>, b: int>)) as t;

select typeof(struct()) as t;

select cast(null as struct<>) is null as n, 1 <> 2 as ne;

-- @setup
create table empty_struct_t (a int, e struct<>) using json;

-- @setup
insert into empty_struct_t select 1, cast(null as struct<>);

describe empty_struct_t;

select a, e, typeof(e) from empty_struct_t;

select struct <> 'a' as x, struct<>'b' as y from values ('b') as v(struct);

select struct <> 'a' || 'b' as x, struct <> struct as y from values ('ab') as v(struct);

select typeof(cast(null as struct<>)) as t;
