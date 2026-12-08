-- Far-future and saturating timestamp values: casts from DOUBLE / DECIMAL, the `::` cast to STRING of a year past
-- 9999, and timestamp_seconds of integral and fractional seconds near the top of the range.
select cast(-1e30d as timestamp) as d, cast(cast(-9223372036854775808 as bigint) as timestamp) as l;

select cast(1e30d as timestamp) as d;

select cast(cast(253402329600 as bigint) as timestamp)::string as s;

select c::string as s from values (timestamp'+10000-01-01 00:00:00') as t(c);

select timestamp'+10000-01-01 00:00:00'::string as s, date'+10000-01-01'::string as d;

select timestamp_seconds(9223372036854) as ts;

select timestamp_seconds(v) as ts from values (cast(9223372036854 as bigint)), (cast(-9223372036854 as bigint)) as t(v);

select timestamp_seconds(9223372036855) as ts;

select timestamp_seconds(cast(9223372036854 as int)) as ts;

select timestamp_seconds(9223372036854.775807bd) as ts;

select timestamp_seconds(9223372036854.775d) as ts;

select timestamp_millis(9223372036854775) as ts, timestamp_millis(-9223372036854775) as neg;

select timestamp_micros(9223372036854775807) as us;

select timestamp_seconds(1700000000.123bd) as a, timestamp_seconds(-1700000000.123bd) as b;

select timestamp_seconds(cast(999999999999.999999 as decimal(18, 6))) as a, timestamp_seconds(cast(1000000 as decimal(18, 6))) as b;

select timestamp_seconds(cast(0.5 as decimal(38, 38))) as a, timestamp_seconds(cast(1700000000.5 as decimal(38, 26))) as b;

select timestamp_seconds(cast(9223372036854 as decimal(13, 0))) as a, timestamp_seconds(cast(-9223372036854 as decimal(13, 0))) as b;

select timestamp_seconds(cast(0.0000001 as decimal(38, 7))) as a;

select timestamp_seconds(cast(-9223372036854.775809 as decimal(38, 6))) as a;
