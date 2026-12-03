-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.session.timeZone=UTC,America/Los_Angeles
select to_timestamp(20240305, 'yyyyMMdd') as ts;

select to_timestamp_ltz(cast(null as int), 'yyyyMMdd') as ts;

select try_to_timestamp(n, fmt) as ts
from values (cast(20240305 as decimal(10, 0)), 'yyyyMMdd') as inputs(n, fmt);

select try_to_timestamp(20240305, cast(null as string)) as ts;

select
    to_timestamp_ntz(20240305, 'dd/MM/yyyy') as ts;

select
    to_timestamp_ntz(20240305, 'yyyyMMdd') as matched,
    to_timestamp_ntz(cast(null as int), 'yyyyMMdd') as missing,
    to_timestamp_ntz(20240305, null) as no_format;

select
    to_timestamp(null, 'yyyyMMdd') as ts,
    to_timestamp_ltz(cast(null as string), 'yyyyMMdd') as ltz,
    to_timestamp_ntz(null, 'yyyyMMdd') as ntz,
    try_to_timestamp(cast(null as string), 'yyyyMMdd') as tried;

select to_timestamp('bad', 'yyyyMMdd') as ts;

select try_to_timestamp('bad', 'yyyyMMdd') as ts;

select
    to_timestamp('20240305+02:00', 'yyyyMMddXXX') as ts,
    to_timestamp_ltz('20240305+02:00', 'yyyyMMddXXX') as ltz,
    to_timestamp_ntz('20240305+02:00', 'yyyyMMddXXX') as ntz,
    try_to_timestamp('20240305+02:00', 'yyyyMMddXXX') as tried;
