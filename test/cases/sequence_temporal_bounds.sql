-- sequence over dates and timestamps: Spark estimates the length from the step (months as 28 days) before building
-- the array, raises past the array size limit, and raises on boundaries the step cannot reach.
select size(sequence(date '2018-01-01', date '9999-12-31', interval 1 month)) as n;

select sequence(date '2018-03-01', date '2018-01-01', interval 1 month) as s;

select sequence(date '2018-01-01', date '2018-03-01', interval -1 month) as s;

select sequence(date '2018-01-01', date '2018-03-01', interval 0 day) as s;

select sequence(date '2018-01-01', date '2018-01-01', interval 0 day) as s;

select sequence(timestamp '2018-01-01 00:00:00', timestamp '9999-12-31 00:00:00', interval 1 second) as s;

select sequence(timestamp '0001-01-01 00:00:00', timestamp '9999-12-31 00:00:00', interval 1 microsecond) as s;

select sequence(date '0001-01-01', date '9999-12-31', interval 1 day)[3652059] as last;

select sequence(date '2018-01-01', date '2018-03-01', interval '1 month -28 days') as s;

select sequence(date '2018-01-01', date '2018-03-01', interval '1 month -40 days') as s;

select sequence(timestamp '2018-01-01 00:00:00', timestamp '2018-01-02 00:00:00', interval '-1 month 40 days') as s;

select size(sequence(d, date '9999-12-31', interval 1 month)) as n from values (date '2018-01-01'), (null), (date '9999-01-01') as t(d);

select sequence(date '2018-01-01', date '2018-01-05') as s, sequence(date '2018-01-05', date '2018-01-01') as r;

select sequence(date '2018-01-01', date '2018-01-03', interval 1 day) as a, sequence(date '2018-01-01', date '2018-01-05', interval 2 days) as b;

select sequence(date '2018-01-01', date '2018-01-03', interval 12 hours) as s;

select sequence(date '2018-01-01', date '2018-01-05', interval 36 hours) as s;

select sequence(date '2018-01-01', date '2018-03-01', interval 0 month) as s;

select sequence(date '2018-01-01', date '2018-01-01', interval 0 month) as s;

select sequence(timestamp '2018-01-01 00:00:00', timestamp '2018-01-01 00:00:00', interval 0 second) as s;

select sequence(timestamp '2018-01-01 00:00:00', timestamp '2018-01-02 00:00:00', interval 0 second) as s;

select sequence(timestamp '2018-01-02 00:00:00', timestamp '2018-01-01 00:00:00', interval 1 hour) as s;

select sequence(date '2018-01-05', date '2018-01-01', interval 1 day) as s;

select sequence(date '2018-01-01', date '2018-01-03', interval '1' day) as s;

select sequence(timestamp '2018-01-01 00:00:00', timestamp '2018-01-01 00:00:03', interval 1 second) as s;
