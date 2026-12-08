-- Generated column names of a CAST whose argument is a column reference with a qualifier: Catalyst's ResolveAliases
-- names a cast of an attribute (t.a) by the attribute, but a struct field access (s.f, t.s.f) is no NamedExpression, so
-- the cast is named by its text.

-- @setup
CREATE TEMPORARY VIEW cf AS SELECT named_struct('f', 1, 'g', 'x', 'h', named_struct('y', 2)) AS s, 1 AS a;

SELECT CAST(s.f AS STRING) FROM cf;

SELECT CAST(a AS STRING), CAST(cf.a AS STRING), CAST(cf.s.f AS STRING) FROM cf;

SELECT CAST(s.f AS BIGINT), TRY_CAST(s.g AS INT), CAST(s.h.y AS STRING) FROM cf;

SELECT CAST(CAST(s.f AS INT) AS STRING), CAST(s.f AS STRING) AS named, s.f FROM cf;

SELECT CAST(x.s.f AS STRING), CAST(x.a AS STRING) FROM cf AS x;

SELECT CAST(s.f AS STRING) FROM cf GROUP BY s.f;

SELECT * FROM (SELECT CAST(s.f AS STRING), CAST(s.g AS STRING) FROM cf);
