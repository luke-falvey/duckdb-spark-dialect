select interval '0-13' year to month as r;

select interval +'-0-12' year to month as r;

select interval '1 25' day to hour as r;

select interval '1 2:60' day to minute as r;

select interval '1:60.5' minute to second as r;

select interval '1:65:00' hour to second as r;

select interval '178956971-0' year to month as r;

select interval '999999999999:00' minute to second as r;

select cast(interval '0-11' year to month as string) as r;

select cast(interval '60:59.5' minute to second as string) as r;

select cast(interval '1 23:59:59' day to second as string) as r;
