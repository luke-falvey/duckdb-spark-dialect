-- date_format with day and month names over the fuzz fixture's dates, including the Julian/Gregorian switch
select d, date_format(d, 'EEE MMM d yyyy') as f, date_format(dateadd(d, 1), 'EEE MMM d yyyy') as g, date_format(dateadd(d, -1), 'EEE MMM d yyyy') as h from values (DATE '1970-01-01'), (DATE '2024-02-29'), (DATE '0001-01-01'), (DATE '9999-12-31'), (DATE '1969-12-31'), (DATE '2023-03-15'), (DATE '2000-01-01'), (DATE '1582-10-15'), (DATE '2024-12-31'), (DATE '2024-01-01'), (DATE '2023-03-15') as x(d) order by d;

select date_format(dateadd(date '1582-10-15', -1), 'EEE MMM d yyyy') as a, date_format(date '1582-10-04', 'EEE MMM d yyyy') as b, date_format(date '0001-01-01', 'EEE MMM d yyyy') as c, date_format(date '1500-03-01', 'EEE MMM d yyyy') as d;
