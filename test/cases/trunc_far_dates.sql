-- trunc(date, fmt) on dates beyond TIMESTAMP's range (Spark's TruncDate works on the DATE)
select trunc(date_from_unix_date(2147483520), 'MM') as m, trunc(date_from_unix_date(-2147483000), 'yy') as y;

select trunc(date_from_unix_date(x), 'quarter') as q, trunc(date_from_unix_date(x), 'week') as w from values (2147483520), (0), (null), (-2147483000) as t(x);

select trunc(date '2024-05-17', 'year') as a, trunc(date '2024-05-17', 'Q') as b, trunc('2024-05-17', 'mon') as c, trunc(date '2024-05-17', 'dd') as d;
