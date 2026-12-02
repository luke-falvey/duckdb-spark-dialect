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

select if(if(true, null, null), 1, 2) as if_result;

select if(case when true then null end, 1, 2) as if_result;

select case when if(true, null, null) then 1 else 2 end as case_result;

select if(cast(null as int), 1, 2) as if_result;

select
    typeof(if(flag, null, null)) as if_type,
    typeof(case when flag then null end) as case_type,
    typeof(if(flag, cast(null as int), null)) as typed_null_type
from values (true), (false) as flags (flag);

select if(if(flag, raise_error(msg), null), 1, 2) as if_result
from values (true, 'selected') as flags (flag, msg);

select if(case when flag then raise_error(msg) end, 1, 2) as if_result
from values (false, 'unselected') as flags (flag, msg);

select case when flag then if(true, raise_error(msg), null) else 2 end as n
from values (true, 'selected') as flags (flag, msg);

select concat(if(flag, raise_error(msg), null), 't') as text_result
from values (true, 'selected') as flags (flag, msg);

select concat(if(flag, raise_error(msg), null), 't') as text_result
from values (false, 'unselected') as flags (flag, msg);

select concat(case when flag then raise_error(msg) end, 't') as text_result
from values (true, 'selected') as flags (flag, msg);

select concat(case when flag then raise_error(msg) end, 't') as text_result
from values (false, 'unselected') as flags (flag, msg);

select concat(if(flag, cast(null as string), 's'), 't') as text_result
from values (true), (false) as flags (flag);
