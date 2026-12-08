-- TimeWindow takes only a literal duration: a NULL literal or a column is an analysis error in Spark
select a, window.start, count(*) as cnt from values ('A1', '2021-01-01 00:00:00'), ('A2', '2021-01-01 00:06:00') as tab(a, b) group by a, window(b, null) order by a;

select a, window.start, count(*) as cnt from values ('A1', '2021-01-01 00:00:00', '5 minutes'), ('A2', '2021-01-01 00:06:00', '5 minutes') as tab(a, b, d) group by a, window(b, d) order by a;

select a, window.start, count(*) as cnt from values ('A1', '2021-01-01 00:00:00'), ('A2', '2021-01-01 00:06:00') as tab(a, b) group by a, window(b, '5 minutes') order by a;

select a, window.start, count(*) as cnt from values ('A1', '2021-01-01 00:00:00'), ('A2', '2021-01-01 00:06:00') as tab(a, b) group by a, window(b, interval 5 minutes) order by a;
