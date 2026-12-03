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
