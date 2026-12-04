-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.session.timeZone=UTC,America/Los_Angeles
select timestamp '2024-03-10 10:30:00' - '2024-03-10';

select timestamp '2024-03-10 10:30:00' - '2024-03-10 10:30:00';

select timestamp '2024-03-10 12:00:00' - '2024-03-09 12:00:00' as across_gap;

select timestamp '2024-03-10 03:30:00' - '2024-03-10 02:30:00' as inside_gap;

select timestamp '2024-11-03 02:30:00' - '2024-11-03T08:30:00Z' as across_overlap;

select timestamp '1970-01-01 00:00:00' - 'epoch' as since_epoch;

select timestamp '1970-01-01 00:00:00' - concat('ep', 'och UTC') as folded_epoch;

select timestamp '2024-02-29 12:00:00' - '2024-02-30' as invalid;

select timestamp '2024-02-29 12:00:00' - cast(null as string) as missing;

select cast(null as timestamp) - 'invalid' as missing;

select timestamp '1970-01-01 00:00:00' - s as elapsed
from
    values ('epoch'), ('1970-01-01') as inputs (s);

select timestamp '1970-01-01 00:00:00' - 'epoch Invalid/Zone' as invalid;

select date '2024-03-10' - '2024-03-09' as days;

select '2024-03-10' - date '2024-03-09' as days;

select t - s as elapsed
from
    values
    (timestamp '2024-03-10 12:00:00', '2024-03-09'),
    (cast(null as timestamp), 'invalid'),
    (timestamp '2024-03-10 12:00:00', cast(null as string))
        as inputs (t, s);

select cast(null as timestamp) - cast(raise_error('unused') as string) as elapsed;

select (select timestamp '2024-03-10 12:00:00') - '2024-03-09' as elapsed;

select t - if(t is null, cast(raise_error('unused') as string), s) as elapsed
from
    values
    (timestamp '2024-03-10 02:00:00', '2024-03-09 00:00:00'),
    (cast(null as timestamp), 'invalid')
        as inputs (t, s);

select (select cast(null as timestamp)) - cast(raise_error('unused') as string) as elapsed;

select (select timestamp '2024-03-10 12:00:00') - cast(raise_error('used') as string) as elapsed;

select timestamp '2024-03-10 12:00:00' - null as missing;
