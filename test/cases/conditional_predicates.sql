-- @matrix spark.sql.ansi.enabled=false,true
-- @exact

select case when null then 1 else 2 end as case_result;

select if(null, 1, 2) as if_result;

select
    case when flag then 1 else 2 end as case_result,
    if(flag, 1, 2) as if_result
from values (true), (false), (cast(null as boolean)) as flags (flag);

select case when true then 1 when flag then 2 else 3 end as case_result
from values (1) as flags (flag);

select if(flag, 'yes', 'no') as if_result
from values ('true'), ('false') as flags (flag);

select case flag when 1 then 'yes' else 'no' end as case_result
from values (1), (2) as flags (flag);

select
    if(false, cast('bad' as int), 1) as if_result,
    case when true then 1 else cast('bad' as int) end as case_result;
