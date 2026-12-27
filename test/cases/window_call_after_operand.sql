-- window(...) or a clause word right after a complete expression: a missing comma is a syntax error, no alias.

-- @setup
CREATE OR REPLACE TEMP VIEW lwq AS SELECT TIMESTAMP'2024-01-01 01:00:00' t, 5 long, 'a' x;

SELECT long window(t, '0 hour') FROM lwq;

SELECT long window(t, '1 hour') FROM lwq;

SELECT x window(t, '1 hour') FROM lwq;

SELECT long window (t) FROM lwq;

SELECT x window (t) FROM lwq;

SELECT long window FROM lwq;

SELECT long abs(t) FROM lwq;

SELECT x abs(5) FROM lwq;

SELECT 1 window(t, '1 hour') FROM lwq;

SELECT long filter(t) FROM lwq;

SELECT x limit(5) FROM lwq;

SELECT x over(t) FROM lwq;

SELECT x qualify(t) FROM lwq;

SELECT long over (t) FROM lwq;

SELECT x limit(t, '0 hour') FROM lwq;

SELECT x where(t, 1) FROM lwq;

SELECT x session_window(t, '1 hour') FROM lwq;

SELECT x FROM lwq WHERE x window(t, '1 hour');

SELECT x FROM lwq ORDER BY x window(t, '1 hour');

SELECT count(*) FROM lwq GROUP BY x window(t, '1 hour');

SELECT count(*) FROM lwq GROUP BY window(t, '1 hour') x;

SELECT x window(t, '1 hour'), count(*) FROM lwq GROUP BY x, window(t, '1 hour');

SELECT (x) window(t, '1 hour'), count(*) FROM lwq GROUP BY x, window(t, '1 hour');

SELECT DISTINCT window(t, '1 hour') w, x FROM lwq;

SELECT x window FROM lwq GROUP BY x, window(t, '1 hour');

SELECT CASE WHEN true THEN window(t, '1 hour') END FROM lwq;

SELECT NOT window(t, '1 hour') IS NULL FROM lwq;

SELECT 1 FROM lwq WHERE x = 'a' AND window(t, '1 hour') IS NOT NULL;

SELECT string(window(t, '1 hour')) || x FROM lwq;

SELECT a, b FROM VALUES (1, 2) window(a, b);

SELECT window(t, '1 hour') window FROM lwq;

SELECT (x) session_window(t, '1 hour'), count(*) FROM lwq GROUP BY x, session_window(t, '1 hour');
