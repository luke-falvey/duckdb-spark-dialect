-- DATE + an ANSI interval far outside TIMESTAMP's range: Spark adds months to the date (DateAddYMInterval) or days
-- and microseconds to the instant (TimestampAddInterval), with no detour through a timestamp range
select date_from_unix_date(-1097262572) as d, date_from_unix_date(-1097262572) + interval 1 year as y;

select date_from_unix_date(cast(123456789012 as bigint)) + interval 1 year as y;

select date_from_unix_date(x) + interval 1 year as y from values (-1097262572), (0), (null), (2000000000) as t(x);

select date_from_unix_date(2000000000) + interval '1-2' year to month as y, date_from_unix_date(-2000000000) - interval 3 month as m;

select date_from_unix_date(2000000000) + interval 1 day as d;

select date_from_unix_date(-2000000000) + interval 36 hours as d;

select add_months(date_from_unix_date(-2000000000), 1) as a, date_from_unix_date(2000000000) + 1 as b;
