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
