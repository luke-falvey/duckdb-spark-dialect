-- @matrix spark.sql.ansi.enabled=false,true
-- @exact

select * from values (null), (interval '1' day), ('bad') as v(x);

select * from values ('1 month'), (null), (interval '2' month) as v(x);

with pairs as (
    select * from values (1, '1 day'), (2, interval '1' day) as v(n, x)
)
select n from pairs;

select * from values (interval '1' day), (cast(null as string)) as v(x);

select * from values (cast(null as interval month)), ('1 month') as v(x);

select * from values ('2'), (1) as v(x);

select * from values (date '2024-01-01'), ('2024-01-02') as v(x);

select * from values (cast('2' as int)), (null), (1) as v(x);

select * from values (cast(1 as string)), ('2'), (null) as v(x);

select * from values (cast('2024-01-01' as date)), (date '2024-01-02') as v(x);

select * from values (cast('1' as interval day)), (interval '2' day), (null) as v(x);

select * from values (interval '1' month, '1'), (null, '2') as v(duration, label);

select * from values (null), (null) as v(x);

select * from values (cast(1 as bigint)), (2) as v(x);

select cast('2' as int) + 1 as n;

select 1 as n union all select cast('2' as int) as n;

-- @setup
create table inline_numbers (n bigint) using parquet;

insert into inline_numbers values (1), (cast('2' as int)), (null);

select * from inline_numbers;

insert into inline_numbers select n from values (1, interval '1' day), (2, 'bad') as v(n, x);

drop table inline_numbers;

select count(*) as n from values (interval '1' hour), (interval '2' day), (null) as v(x);

select * from values (cast(interval '1' day as string)), ('other') as v(x);

select * from values (interval '1' day), (interval '2' hour), ('bad') as v(x);

-- @setup
create table inline_labels (label string) using parquet;

insert into inline_labels values (cast(1 as string)), ('ok');

insert into inline_labels values (interval '1' day), ('bad');

drop table inline_labels;
