-- A field of a select-list alias (SELECT named_struct('a', id) AS w ... ORDER BY w.a): Spark resolves ORDER BY
-- against the select list, so w.a is the field a of the alias w; GROUP BY / HAVING as Spark allows; a table or a
-- column named w takes precedence.
CREATE TEMPORARY VIEW sf AS SELECT * FROM VALUES (1, 'x', 10), (2, 'y', 20), (3, 'x', 30) AS sf(id, g, v);

CREATE TEMPORARY VIEW sw AS SELECT * FROM VALUES (1, named_struct('a', 100)), (2, named_struct('a', 50)) AS sw(id, w);

SELECT named_struct('a', id) AS w FROM sf ORDER BY w.a DESC;

SELECT named_struct('a', id, 'b', g) AS w FROM sf ORDER BY w.b, w.a;

SELECT id, named_struct('start', v) AS w FROM sf ORDER BY w.start DESC;

SELECT named_struct('a', id) AS w FROM sf ORDER BY w.a + 1;

SELECT named_struct('a', id) AS w FROM sf ORDER BY w;

SELECT named_struct('a', id) AS w FROM sf ORDER BY w.missing;

SELECT struct(id AS a) AS w FROM sf ORDER BY w.a DESC;

SELECT named_struct('a', g) AS w, count(*) AS n FROM sf GROUP BY g ORDER BY w.a;

SELECT named_struct('a', g) AS w, count(*) AS n FROM sf GROUP BY w ORDER BY n, w.a;

SELECT named_struct('a', g) AS w, count(*) AS n FROM sf GROUP BY w.a;

SELECT named_struct('a', g) AS w, sum(v) AS s FROM sf GROUP BY g HAVING w.a = 'x';

SELECT max(named_struct('a', v)) AS w FROM sf HAVING w.a > 0;

SELECT named_struct('a', id) AS w FROM sf WHERE w.a > 1;

SELECT sw.id, named_struct('a', sw.id) AS w FROM sw ORDER BY w.a;

SELECT id, named_struct('a', id) AS w FROM sw ORDER BY w.a;

SELECT id, w FROM sw ORDER BY w.a;

SELECT sw.id, named_struct('b', sw.id) AS w FROM sw ORDER BY w.a;

SELECT named_struct('a', v) AS sf FROM sf ORDER BY sf.a;

SELECT named_struct('a', v) AS sf FROM sf ORDER BY sf.id;

SELECT named_struct('a', id, 'b', named_struct('c', v)) AS w FROM sf ORDER BY w.b.c DESC;

SELECT DISTINCT named_struct('a', g) AS w FROM sf ORDER BY w.a;

SELECT named_struct('a', id) AS w FROM sf UNION ALL SELECT named_struct('a', 9) ORDER BY w.a;
