-- sequence with a month step: Spark computes each element as start + i * step (TemporalSequenceImpl), so a day
-- clamped at a short month comes back at the next long one (Jan 31, Feb 29, Mar 31)
select sequence(date '2020-01-31', date '2020-06-30', interval 1 month) as s;

select sequence(date '2020-01-31', date '2020-06-29', interval 1 month) as s;

select sequence(date '2020-08-31', date '2020-01-01', interval -1 month) as s;

select sequence(timestamp '2020-01-31 10:00:00', timestamp '2020-06-30 12:00:00', interval 1 month) as s;

select sequence(date '2019-01-31', date '2021-12-31', interval 1 year) as y, sequence(date '2020-02-29', date '2024-03-01', interval 1 year) as l;

select sequence(date '2020-01-31', date '2020-12-31', interval '0-2' year to month) as s;

select sequence(date '2020-01-31', date '2020-06-30', make_interval(0, 1, 0, 1, 0, 0, 0)) as s;

select sequence(timestamp '2020-01-31 00:00:00', timestamp '2020-05-31 00:00:00', make_interval(0, 1, 0, 0, 12, 0, 0)) as s;

select sequence(d, date '2020-05-31', interval 1 month) as s from values (date '2020-01-31'), (date '2020-01-30'), (null) as t(d);

select sequence(date '2020-05-31', date '2020-01-31', make_interval(0, -1, 0, -1, 0, 0, 0)) as s;

select size(sequence(date '2020-01-01', date '2021-01-01', make_interval(0, 1, 0, -27, 0, 0, 0))) as n;
