-- MakeTimestamp reads its DECIMAL(16, 6) seconds as secAndMicros.toUnscaledLong.toInt: the low 32 bits of the
-- microseconds, so seconds beyond about 2147 wrap (-2147483648 seconds is 0 microseconds).
select make_timestamp(2019, 6, 30, 23, 59, -2147483648) as a, make_timestamp_ntz(2019, 6, 30, 23, 59, -2147483648) as b;

select make_timestamp_ltz(2019, 6, 30, 23, 59, -2147483648) as a;

select make_timestamp(2019, 6, 30, 23, 59, 4294.967296) as a, make_timestamp(2019, 6, 30, 23, 59, 4294.967297) as b;

select make_timestamp(2019, 6, 30, 23, 59, 4324.967296) as a;

select make_timestamp(2019, 6, 30, 23, 59, s) as ts from values (-2147483648), (1), (null), (2147483647) as t(s);

select make_timestamp(2019, 6, 30, 23, 59, 2147483647) as a;

select make_timestamp(2019, 6, 30, 23, 59, 9999999999.999999) as a;

select make_timestamp(2019, 6, 30, 23, 59, -4294.967296) as a, make_timestamp(2019, 6, 30, 23, 59, -1) as b;

select make_timestamp_ntz(2019, 6, 30, 23, 59, cast(-9934070377.086975 as decimal(16, 6))) as a, make_timestamp_ntz(2019, 6, 30, 23, 59, cast(8607887615.297280 as decimal(16, 6))) as b;

select make_timestamp(2019, 6, 30, 23, 59, 1e10d) as a, make_timestamp(2019, 6, 30, 23, 59, cast('NaN' as double)) as b;

select make_timestamp(2019, 6, 30, 23, 59, 30.0000005d) as a, make_timestamp(2019, 6, 30, 23, 59, 59.9999995d) as b;
