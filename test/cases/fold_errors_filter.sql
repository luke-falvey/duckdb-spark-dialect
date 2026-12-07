-- @matrix spark.sql.ansi.enabled=false,true
-- Spark's ConstantFolding evaluates the foldable parts of a filter condition while optimizing: an ANSI cast
-- error is raised even when no row reaches it; And / Or are left-associative, and only the leading run of
-- foldable operands short-circuits

select * from range(3) t where id > 5 and cast('x' as int) = 1;

select id from range(3) t where id > 5 and cast('x' as int) = id;

select * from range(3) t where id < 0 and (case when id > 100 then 1/0 else 1 end) = 1;

select * from range(3) t where false and cast('x' as int) = 1;

select * from range(3) t where true or cast('x' as int) = 1 limit 1;

select * from (select * from range(3) t where cast('x' as int) = 1) limit 0;

select * from range(3) t where id > 1 and false and cast('x' as int) = 1;

select * from range(3) t where false and cast('x' as int) = 1 and id > 1;

select * from range(3) t where id > 1 or cast('x' as int) = 1;

select * from range(3) t where cast('x' as int) = 1 and false;

select * from range(3) t where id > 1 and (false or cast('x' as int) = 1);
