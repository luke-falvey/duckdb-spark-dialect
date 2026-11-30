select interval '0' month + interval '0' day as r;

select interval '0' month - interval '0' day as r;

select interval '0' day - interval '0' month as r;

select interval '0' month = interval '0' day as r;

select interval '0' month < interval '0' day as r;

select interval '0' month in (interval '0' day) as r;

select interval '0' month between interval '0' day and interval '1' day as r;

select case when true then interval '0' month else interval '0' day end as r;

select coalesce(cast(null as interval month), interval '0' day) as r;

select greatest(interval '0' month, interval '0' day) as r;

select array(interval '0' month, interval '0' day) as r;

select interval '0' month as r
union all
select interval '0' day as r;

select typeof(interval '0' day + interval '0' hour) as r;

select date '2024-01-31' + interval '1' month + interval '1' day as r;
