-- @matrix spark.sql.ansi.enabled=false,true
-- @exact
select
    s,
    cast(cast(s as timestamp) as bigint) as whole_seconds,
    try_cast(try_cast(s as timestamp) as bigint) as tried_seconds,
    unix_micros(cast(s as timestamp)) as micros,
    unix_micros(try_cast(s as timestamp)) as tried_micros
from
    values
    (-9223372036854775808l),
    (-9223372036855l),
    (-9223372036854l),
    (-1l),
    (0l),
    (9223372036854l),
    (cast(null as bigint)) as inputs (s);

select
    unix_micros(cast(cast(-128 as tinyint) as timestamp)) as byte_micros,
    unix_micros(try_cast(cast(32767 as smallint) as timestamp)) as short_micros,
    unix_micros(cast(cast(-2147483648 as int) as timestamp)) as int_micros;

select
    unix_micros(cast(-9223372036855l as timestamp) + interval 2 microseconds) as plus_two,
    unix_micros(interval 2 microseconds + cast(-9223372036855l as timestamp)) as reversed,
    unix_micros(cast(-9223372036855l as timestamp) - interval '-2' microseconds) as minus_negative;

select
    s,
    unix_micros(cast(s as timestamp) + delta) as added,
    unix_micros(delta + cast(s as timestamp)) as reversed,
    unix_micros(cast(s as timestamp) - delta) as subtracted
from
    values
    (-9223372036855l, interval 0 microseconds),
    (0l, interval 1 microsecond),
    (cast(null as bigint), interval 1 microsecond),
    (-9223372036855l, cast(null as interval second)) as inputs (s, delta);

select
    cast(-9223372036855l as timestamp)
    - (cast(-9223372036855l as timestamp) + interval 2 microseconds) as elapsed;

select unix_micros(cast(-9223372036855l as timestamp) - interval 1 microsecond) as below_min;

select unix_micros(try_subtract(cast(-9223372036855l as timestamp), interval 1 microsecond)) as below_min;

-- @xfail timestamp-reserved-micros DuckDB reserves this finite Spark result for negative infinity; return NULL.
select unix_micros(cast(-9223372036855l as timestamp) + interval 1 microsecond) as reserved;

select cast(0l as timestamp) - cast(-9223372036855l as timestamp) as elapsed;

select cast(-9223372036855l as timestamp) - cast(0l as timestamp) as elapsed;

select try_subtract(cast(0l as timestamp), cast(-9223372036855l as timestamp)) as elapsed;

select unix_micros(cast(-9223372036855l as timestamp) - interval '-106751991 04:00:54.775808' day to second) as us;

select try_add(interval 775808 microseconds, cast(9223372036854l as timestamp)) as above_max;

select interval 1 microsecond - cast(-9223372036855l as timestamp) as invalid_order;

-- @xfail timestamp-reserved-micros Spark saturates to INT64_MAX, DuckDB's positive infinity.
select unix_micros(cast(9223372036855l as timestamp)) as micros;

-- @xfail timestamp-reserved-micros Spark saturates to INT64_MAX, DuckDB's positive infinity.
select unix_micros(try_cast(9223372036855l as timestamp)) as micros;
