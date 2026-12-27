-- A clause word as the last alias before FROM, relations checked behind it, trailing commas and unclosed windows.

-- @setup
CREATE OR REPLACE TEMP VIEW lwr AS SELECT TIMESTAMP'2024-01-01 01:00:00' t, 5 b;

-- @setup
CREATE TABLE ipz(id INT, w INT, p INT) USING parquet PARTITIONED BY (p);

-- @setup
CREATE TABLE ipy(id INT, w INT) USING parquet;

SELECT a, sum(b) OVER (PARTITION BY a) where FROM VALUES (1, 2), (1, 3)(a, b);

SELECT a FROM VALUES (1, 2), (1, 3)(a, b);

SELECT a w FROM VALUES (1, 2), (1, 3)(a, b);

SELECT a where FROM VALUES (1, 2)(a, b);

SELECT a limit FROM VALUES (1, 2)(a, b);

SELECT a where FROM (SELECT 1 a)(a);

SELECT a FROM (SELECT 1)(a);

INSERT INTO ipz PARTITION (p = 1) (id, w) VALUES (3, );

INSERT INTO ipz PARTITION (p = 1) (id, w) VALUES (, 3);

INSERT INTO ipz PARTITION (p = 1) (id, w,) VALUES (3, 4);

INSERT INTO ipz PARTITION (p = 1) VALUES (3, 4,);

INSERT INTO ipz PARTITION (p = 1) VALUES (3, 4),;

INSERT INTO ipz PARTITION (p = 1) VALUES (3, );

INSERT INTO ipz PARTITION (p = 1,) VALUES (3, 4);

INSERT INTO ipy (id, w) VALUES (3, );

INSERT INTO ipy (id) VALUES (3, );

INSERT INTO ipy VALUES (3, );

INSERT INTO ipy VALUES (3, 4,);

INSERT INTO ipz PARTITION (p = 1) (w, id) VALUES (3, );

INSERT INTO ipz PARTITION (p) (id, w) VALUES (3, 4, );

INSERT INTO ipz PARTITION (p = 1) (id, w) SELECT 3,;

SELECT count(*) FROM lwr GROUP BY session_window(t, 5;

SELECT count(*) FROM lwr GROUP BY session_window(t, '5 minutes';

SELECT count(*) FROM lwr GROUP BY window(t, '5 minutes';

SELECT window(t, '5 minutes' FROM lwr;

SELECT count(*) FROM lwr GROUP BY b, window(t, '5 minutes';

SELECT count(*) FROM lwr GROUP BY window(t, '5 minutes'));

SELECT * FROM lwr WHERE window(t, '5 minutes' IS NOT NULL;

SELECT count(*) FROM (SELECT 1 FROM lwr GROUP BY window(t, '5 minutes');

SELECT count(*) FROM lwr GROUP BY window(t, '5 minutes',);

SELECT window(t, '5 minutes',) FROM lwr;

SELECT window(t,, '5 minutes') FROM lwr;

SELECT a having FROM VALUES (1, 2)(a, b);

SELECT a join FROM VALUES (1, 2)(a, b);

SELECT a on FROM VALUES (1, 2)(a, b);

SELECT a where FROM VALUES (1, 2) t(a, b) WHERE b = 2;

SELECT a limit FROM VALUES (1, 2), (3, 4) t(a, then) LIMIT 1;

SELECT sum(b) having FROM VALUES (1, 2) t(then, b) GROUP BY then HAVING sum(b) > 1;

SELECT a on FROM VALUES (1, 2) t(a, b) JOIN VALUES (1, 3) u(a, c) ON t.a = u.a;

SELECT a on FROM VALUES (1, 2) t(a, b) JOIN VALUES (1, 3) u(a, c) USING (a);

SELECT a IS DISTINCT FROM b FROM VALUES (1, 2) t(a, b);

SELECT a IS NOT DISTINCT FROM b where FROM VALUES (1, 2) where(a, b);

SELECT a distinct FROM VALUES (1, 2) t(a, b);

SELECT trim(BOTH 'x' FROM 'xax') having FROM VALUES (1, 2) t(a, b);

SELECT extract(YEAR FROM DATE'2024-01-01') where FROM VALUES (1) limit(a);

SELECT a order FROM VALUES (1, 2) t(a, b) ORDER BY b;

SELECT a group FROM VALUES (1, 2) t(a, b) GROUP BY a;

SELECT a window FROM VALUES (1, 2) t(a, b) WHERE a = 1;

SELECT 1 where FROM lwr;

SELECT a and FROM VALUES (1, 2) t(a, b);

SELECT a in FROM VALUES (1, 2) t(a, b);

SELECT a over FROM VALUES (1, 2) t(a, b);

SELECT a when FROM VALUES (1, 2) t(a, b);

SELECT a lateral FROM VALUES (1, 2) t(a, b) LATERAL VIEW explode(array(1)) where AS having;

SELECT t(1) where FROM lwr;
