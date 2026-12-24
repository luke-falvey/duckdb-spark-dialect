-- DateAdd / DateSub add an int day count that wraps on overflow, also for date +/- int and try_add / try_subtract
-- (only the wrapped day counts DuckDB reserves, INT_MIN and +-INT_MAX, differ: U14).
select try_subtract(date '2021-01-02', -2147483648) as a, try_add(date '2021-01-01', 2147483647) as b;

select date '2021-01-01' + 2147483647 as a, date '2021-01-02' - (-2147483648) as b;

select try_add(2147483647, date '2021-01-01') as a, 2147483647 + date '2021-01-01' as b;

select try_add(date '2021-01-01', x) as a, date '2021-01-01' + x as b from values (1), (2147483647), (null) as t(x);

select try_subtract(date '2021-01-02', x) as a, date '2021-01-02' - x as b from values (-2147483648), (1), (null) as t(x);

select date '2021-01-01' + 1y as a, date '2021-01-01' - 1s as b, 1 + date '2021-01-01' as c;

select date_add(date '2021-01-01', 2147483647) as a, date_sub(date '2021-01-02', -2147483648) as b;
