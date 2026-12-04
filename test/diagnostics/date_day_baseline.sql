-- @matrix spark.sql.ansi.enabled=false,true
select date_add(cast(null as date), cast(element_at(array(1), 0) as string));

select date_add(date '2024-01-05', cast(element_at(array(1), 0) as string));

select date_sub(cast(null as date), cast(element_at(array(1), 0) as string));

select date_sub(date '2024-01-05', cast(element_at(array(1), 0) as string));

select date_add(date '2024-01-05', left('1', 1));

select date_sub(date '2024-01-05', left('1', 1));

select date_add(
    case when rand() >= 0 then cast(null as date) else date '2024-01-05' end,
    (select cast(raise_error('unused') as int))
);

select date_sub(
    case when rand() >= 0 then cast(null as date) else date '2024-01-05' end,
    (select cast(raise_error('unused') as int))
);

select date_add(date '2024-01-05', (select cast(raise_error('selected') as int)));

select date_sub(date '2024-01-05', (select cast(raise_error('selected') as int)));

select date_sub(case when rand() >= 0 then cast(null as date) else date '2024-01-05' end, '1.2');
