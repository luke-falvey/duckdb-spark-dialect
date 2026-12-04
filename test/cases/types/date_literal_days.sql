-- @matrix spark.sql.ansi.enabled=false,true
select date_add(date '2024-01-05', '1.2');

select date_sub(date '2024-01-05', '1.2');

select dateadd(date '2024-01-05', '2147483648');

select date_sub(date '2024-01-05', '0x10');

select date_add(date '2024-01-05', '1e1');

select date_add(cast(null as date), '1.2');

select date_sub(cast(null as date), '1.2');

select case when false then date_sub(date '2024-01-05', 'bad') else date '2024-01-05' end as selected;

select
    date_add(date '2024-01-05', '1'),
    date_sub(date '2024-01-05', '-2'),
    dateadd(date '2024-01-05', 1y),
    date_sub(date '2024-01-05', cast(null as int));

select date_add(date '2024-01-05', (select cast(raise_error('selected') as int))) as shifted;

select date_sub(date '2024-01-05', (select cast(raise_error('selected') as int))) as shifted;

select date_sub(timestamp '2024-01-05 00:00:00Z', '1.2');

select date_sub(timestamp_ntz '2024-01-05', '1.2');

select date_add((timestamp '2024-01-05 03:00:00+03:00'), "1.2");

select dateadd(timestamp_ntz "2024-01-05", '0x10');

select
    date_add(timestamp '2024-01-05 00:00:00Z', '1'),
    date_sub(timestamp_ntz '2024-01-05', '2'),
    dateadd(timestamp '2024-01-05 03:00:00+03:00', '-1');

select
    date_sub(timestamp_ntz '2024-01-05', cast(null as int)) as missing_days,
    date_add(cast(null as timestamp), '1.2') as missing_date;

select case when false then dateadd(timestamp_ntz '2024-01-05', '1.2') else date '2024-01-05' end as selected;

-- @set spark.sql.ansi.enabled=true
select date_add(date '2024-01-05', cast(element_at(array(1), 0) as string));

-- @set spark.sql.ansi.enabled=true
select date_sub(cast(null as date), cast(element_at(array(1), 0) as string));

-- @set spark.sql.ansi.enabled=true
select
    date_add(date '2024-01-05', left('1', 1)),
    date_sub(date '2024-01-05', left('1', 1));
