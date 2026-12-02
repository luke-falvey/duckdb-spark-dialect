-- @matrix spark.sql.ansi.enabled=false,true
select assert_true(true) as ok;

select assert_true(false, 'failed') as failed;

select assert_true(null, 'failed') as failed;

select assert_true(cast(null as boolean), 'failed') as failed;

select assert_true(cast(null as string), 'failed') as invalid_condition;

select assert_true('true') as invalid_condition;

select assert_true(1, 'failed') as invalid_condition where false;

select assert_true(x, 'failed') as invalid_condition
from values (1), (null) as t(x) where false;

select assert_true(true, array(1)) as invalid_message;

select assert_true(true, map(1, 'a')) as invalid_message;

select assert_true(true, named_struct('a', 1)) as invalid_message;

select assert_true(false, m) as invalid_message
from values (cast(null as array<string>)) as t(m) where false;

select assert_true(true, (select array(1))) as invalid_message;

select assert_true(true, 'unused') as ok;

select assert_true(true, null) as ok;
