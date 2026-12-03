-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.session.timeZone=UTC,America/Los_Angeles
select date '2024-03-10' - '2024-03-10';

select
    d - s as elapsed,
    s - d as reversed
from
    values
    (date '2024-03-11', '2024-03-09 23:30:00'),
    (date '2024-03-08', '2024-03-10'),
    (cast(null as date), '2024-03-09'),
    (date '2024-03-11', cast(null as string))
        as inputs (d, s);

select date '2024-03-10' - '1' as elapsed;

select date '2024-03-10' - '2024-02-30' as elapsed;

select date '2024-03-10' - cast(null as string) as elapsed;

select
    date '2024-03-10' - null as missing_days,
    date '2024-03-10' - cast(null as int) as typed_days,
    null - date '2024-03-10' as missing_date,
    cast(null as string) - date '2024-03-10' as missing_text;

select '2024-03-11' - date '2024-03-09' as elapsed;

select 'invalid' - date '2024-03-10' as elapsed;

select d - s as elapsed
from
    values
    (cast(null as date), 'invalid'),
    (date '2024-03-10', '2024-03-09')
        as inputs (d, s);

select cast(null as date) - cast(raise_error('unused') as string) as elapsed;

select (select date '2024-03-11') - s as elapsed
from
    values ('2024-03-09'), (cast(null as string)) as inputs (s);

select d - cast(raise_error('used') as string) as elapsed
from
    values (date '2024-03-11') as inputs (d);

select date '1970-01-02' - 'epoch' as elapsed;

select date '1970-01-02' - concat('ep', 'och') as elapsed;

select date '1970-01-02' - s as elapsed
from
    values ('epoch'), ('1970-01-01') as inputs (s);

select
    current_date() - 'now' as since_now,
    current_date() - '  ToDaY  ' as since_today,
    current_date() - 'tomorrow UTC' as since_tomorrow,
    current_date() - 'yesterday America/Los_Angeles' as since_yesterday,
    date '1970-01-02' - 'EPOCH UTC' as since_epoch;

select current_date() - 'now UTC' as elapsed;

select current_date() - 'today Invalid/Zone' as elapsed;
