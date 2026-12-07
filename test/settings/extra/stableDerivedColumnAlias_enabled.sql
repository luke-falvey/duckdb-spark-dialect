-- true: an unaliased select item is named by its text without white space, keywords of the syntax, types, units and
-- number literals upper-cased, identifiers and function names as written; columns, fields of a column, a CAST of a
-- column and generators keep their names; aliases are kept
SELECT array(1, 2)[0], ARRAY(1), map(1, 2), struct(1), upper ( 'x' ), x IN (1, 2), sum(x) OVER (), 'a' || 'b', - 1, 1l, coalesce(x, 1), if(x > 0, 1, 2), date '2024-01-01', x, t.x, cast(1 as int), 'q', NULL, true, 1.5BD, (x), -x, x + 1 AS named, x + 2 other FROM VALUES (1) t(x);

SELECT count(*), sum(x), Sum(X + 1), max(x) + 1, count(x) FILTER (WHERE x > 0), first(x), count(distinct x), percentile_cont(0.5) within group (order by x) FROM VALUES (1) t(x);

SELECT extract(year from d), substring('abc' from 1 for 2), substring('abc', 1, 2), position('b' in 'abc'), position('b', 'abc'), trim(both ' ' from ' a '), trim(' a '), left('abc', 1), timestampadd(day, 1, d), date_add(d, 1), interval 1 day, x between 0 and 2, x is null, (x + 1), date(d), try_cast(x as string), cast(x + 1 as string) FROM VALUES (1, DATE '2024-01-01') t(x, d);

SELECT year + 1, t.year + 0, array(year), if(year > 0, 1, 2), year IS NOT NULL, CASE WHEN year = 1 THEN 'a' END FROM (SELECT 1 AS year) t;

SELECT explode(array(1, 2)) ORDER BY 1;

-- a view keeps the names of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW sdca_v AS SELECT 1  +  1, upper('x');

-- @set spark.sql.stableDerivedColumnAlias.enabled=false
SELECT * FROM sdca_v;

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT struct(1 AS a).a, x in (1, 2), sum(x) over (), not (x = 1), filter(array(1), y -> y > 0) FROM VALUES (1) t(x);

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT count(x) filter (where x > 0), sum(x) FILTER (WHERE x > 1) FROM VALUES (1) t(x);

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT .5, 9223372036854775808, INTERVAL 1 DAY 2 HOURS, TIMESTAMP '2024-01-01 00:00:00+05:00', timestamp_ntz '2024-01-01', `a` + 1, a + `a` FROM VALUES (1) t(a);

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT 1  +  1, (SELECT max(b) FROM VALUES (1) u(b)) FROM VALUES (1) t(a) WHERE true;
