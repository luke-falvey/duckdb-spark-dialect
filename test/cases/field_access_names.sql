-- Generated column names of field and key access the parser cannot type: Spark prints a map's key written m.k as
-- m[k] (GetMapValue) and a struct's field written s['f'] as s.f (GetStructField), also inside an expression.

-- @setup
CREATE TEMPORARY VIEW fa AS SELECT named_struct('f', 1, 'g', 'x') AS s, map('k', 1) AS m, 1 AS a;

SELECT CAST(m.k AS STRING), CAST(m['k'] AS STRING), m.k, m['k'], fa.m.k, CAST(fa.m.k AS STRING) FROM fa;

SELECT CAST(s['f'] AS STRING), s['f'], upper(s['g']), s.f, CAST(s.f AS STRING) FROM fa;

SELECT m.k + 1, s['f'] + m.k, concat(s['g'], 'y') FROM fa;
