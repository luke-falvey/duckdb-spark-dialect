-- @matrix spark.sql.ansi.enabled=false,true
-- a pattern per row (not a constant): Spark compiles it per row; a NULL subject or pattern is NULL
select s rlike p from values (cast(null as string), 'a('), ('abc', cast(null as string)), ('abc', 'b') as t(s, p);

select s rlike p from values ('abc', 'a(') as t(s, p);

select regexp_like(s, p) from values ('abc', 'b'), ('abc', 'c$'), ('abc', 'x') as t(s, p);

select regexp_instr(s, p) from values (cast(null as string), 'a('), ('abcabc', 'c'), ('xx', cast(null as string)) as t(s, p);

select regexp_instr(s, p) from values ('abc', 'a(') as t(s, p);

-- a lambda in the pattern: interpreted, the bare PatternSyntaxException
select regexp('abc', transform(array(p), e -> e)[0]) from values ('a(') as t(p);

-- a lambda in the subject only: PATTERN
select rlike(transform(array(s), e -> e)[0], 'a(') from values ('abc') as t(s);

select regexp_extract(s, p, 0) from values ('abc', 'a(') as t(s, p);
