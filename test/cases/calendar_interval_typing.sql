select make_interval() = make_interval() as r;

select cast('1 month' as interval) < make_interval() as r;

select make_interval() + interval '0' month as r;

select make_interval() - interval '0' month as r;

select interval '0' day - make_interval() as r;

select make_interval() = interval '0' day as r;

select sum(make_interval()) as r;

select avg(make_interval()) as r;

select min(make_interval()) as r;

select max(make_interval()) as r;

select sort_array(array(make_interval())) as r;

select make_interval() as r order by r;

select greatest(make_interval(), make_interval()) as r;

select cast(make_interval(1) * 2 as string) as r;

select cast(make_interval(1) / 2 as string) as r;

select cast(make_interval(1) + make_interval(1) as string) as r;

create table tp using parquet as
select interval '1' day as i, interval '2' month as m;

select i from tp order by i;

select max(i), min(m) from tp;

select sum(i) from tp;

select * from tp where i > interval '2' hour;

select m < interval '1' year as r from tp;

select count(*) as n from (select i from tp union select interval '1' day as i) as u;

create table d (i interval day to second) using parquet;

insert into d values (interval '1 0:0:0' day to second);

select avg(i) from d;

cache table cc as select interval '1' day as i;

select i from cc order by i;

uncache table cc;

drop table d;

drop table tp;
