-- @matrix spark.sql.ansi.enabled=false,true
select
    hex(9223372036854775808D) as double_boundary,
    hex(cast(9223372036854775808D as float)) as float_boundary,
    hex(-9223372036854775808D) as negative_boundary;

select hex(9223372036854777856D) as double_overflow;

select hex(9223372036854775808BD) as decimal_overflow;

select hex(make_interval(1)) as calendar_interval;

select
    hex(interval '1' day) as day_interval,
    hex(interval '1' month) as month_interval,
    hex(-1) as negative_integer,
    hex(x'00FF80') as binary_value;
