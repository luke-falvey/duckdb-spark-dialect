-- @config spark.sql.session.timeZone=America/Los_Angeles
-- Spark's CAST(integral AS TIMESTAMP) saturates to Long.MaxValue microseconds; west of UTC its session wall clock is
-- finite. The dialect gives that wall clock; what converts it back to an instant must not raise.
select cast(v as timestamp) as ts, cast(cast(v as timestamp) as string) as text
from values (cast(1 as bigint)), (cast(9223372036854775807 as bigint)), (null) as t(v);

select try_cast(cast(9223372036854775807 as bigint) as timestamp) as ts;

select cast(cast(9223372036854 as bigint) as timestamp) as ts;

select cast(cast(v as timestamp) as date) as d, year(cast(v as timestamp)) as y
from values (cast(9223372036854775807 as bigint)) as t(v);

select cast(v as timestamp) > timestamp'2020-01-01' as later
from values (cast(9223372036854775807 as bigint)) as t(v);

select cast(cast(v as timestamp) as timestamp_ntz) as ntz
from values (cast(9223372036854775807 as bigint)) as t(v);

select unix_micros(cast(v as timestamp)) as micros, unix_seconds(cast(v as timestamp)) as seconds
from values (cast(9223372036854775807 as bigint)) as t(v);

select cast(cast(v as timestamp) as bigint) as seconds
from values (cast(9223372036854775807 as bigint)) as t(v);
