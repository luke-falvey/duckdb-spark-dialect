-- Smaller differences fixed after the parity work: HAVING subqueries that read the select list, window names in two
-- cases, lambdas over untyped NULLs, levenshtein's NULL threshold, equal CASE branches with an IN subquery

CREATE TABLE cnt (a INT, Bc INT) USING parquet;

CREATE TABLE cnu (A INT, d INT) USING parquet;

INSERT INTO cnt VALUES (1, 2), (2, 3);

INSERT INTO cnu VALUES (1, 2), (2, 3);

SELECT bc FROM cnt GROUP BY bc HAVING max(a) IN (SELECT a FROM cnu) ORDER BY bc;

SELECT bc FROM cnt GROUP BY bc HAVING bc IN (SELECT d FROM cnu WHERE d = bc) ORDER BY bc;

SELECT bc, max(a) FROM cnt GROUP BY bc HAVING EXISTS (SELECT 1 FROM cnu WHERE d = cnt.bc) ORDER BY bc;

SELECT A, bc FROM cnt GROUP BY a, bc HAVING a = (SELECT max(d) - 2 FROM cnu WHERE d = bc);

SELECT a, NOT CASE WHEN a > 0 THEN a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) ELSE a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) END FROM VALUES (1), (2), (NULL) AS t(a);

SELECT a, NOT IF(a > 0, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) FROM VALUES (1), (2), (NULL) AS t(a);

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE CASE WHEN a > 0 THEN a IN (SELECT 1) WHEN a < 0 THEN a IN (SELECT 1) ELSE a IN (SELECT 1) END;

SELECT a, CASE a WHEN 1 THEN a IN (SELECT 1) ELSE a IN (SELECT 1) END FROM VALUES (1), (2), (NULL) AS t(a);

SELECT levenshtein(a, b, t), count(*) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t) GROUP BY levenshtein(a, b, t);

SELECT max(levenshtein(a, b, t)), sum(1) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t) HAVING max(levenshtein(a, b, t)) IS NULL;

SELECT map('x', a, 'x', a)[a] FROM VALUES ('x'), ('y') v(a) GROUP BY map('x', a, 'x', a)[a];

SELECT * FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t) WHERE levenshtein(a, b, t) = -1;

SELECT * FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t) WHERE levenshtein(a, b, t) IS NULL;

SELECT * FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t) WHERE levenshtein(a, b, t) = -1 OR a = 'a';

SELECT * FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t) WHERE levenshtein(a, b, t) <=> -1;

SELECT levenshtein(a, b, t) IS NULL, levenshtein(a, b, t) IS NOT NULL, coalesce(levenshtein(a, b, t), 7) FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t);

SELECT DISTINCT levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', NULL) AS v(a, b, t);

SELECT map('x', a)[a] FROM VALUES ('x'), ('y') v(a) GROUP BY map('x', a)[a];

SELECT A, bc FROM cnt GROUP BY a, bc HAVING a = (SELECT max(d) - 1 FROM cnu WHERE d = bc);

SELECT bc AS z FROM cnt GROUP BY bc HAVING EXISTS (SELECT 1 FROM cnu WHERE d = z) ORDER BY z;

SELECT bc, max(a) AS m FROM cnt GROUP BY bc HAVING EXISTS (SELECT 1 FROM cnu WHERE cnu.a = m) ORDER BY bc;

SELECT t.bc FROM cnt t JOIN cnu u ON t.a = u.a GROUP BY t.bc HAVING EXISTS (SELECT 1 FROM cnu WHERE d = bc);

SELECT a, bc FROM cnt GROUP BY a, bc HAVING EXISTS (SELECT a FROM cnu WHERE a = 1);

SELECT map('x', 1, 'x', 2)[a], count(*) FROM VALUES ('x'), ('y') v(a) GROUP BY map('x', 1, 'x', 2)[a];

SELECT sum(a) OVER W FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a);

SELECT sum(a) OVER (W) FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a);

SELECT sum(a) OVER `w` FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a);

SELECT sum(a) OVER b FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a), b AS w;

SELECT sum(a) OVER b FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a), b AS W;

SELECT sum(a) OVER w FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a), w AS (ORDER BY a DESC);

SELECT array_sort(a, (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT zip_with(a, array(1), (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT zip_with(array(1), a, (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT map_filter(a, (x, y) -> true) FROM VALUES (NULL) t(a);

SELECT transform_keys(a, (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT transform_values(a, (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT map_zip_with(a, map(1, 2), (k, x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT forall(a, x -> true) FROM VALUES (NULL) t(a);

SELECT reduce(a, 0, (x, y) -> 1) FROM VALUES (NULL) t(a);

SELECT array_sort(NULL, (x, y) -> 1);

SELECT aggregate(NULL, 0, (x, y) -> 1);

SELECT zip_with(NULL, NULL, (x, y) -> 1);

SELECT map_filter(NULL, (x, y) -> true);

SELECT transform(array(NULL), x -> 1) FROM VALUES (NULL) t(a);

SELECT a FROM range(a);

SELECT a FROM explode(b);

SELECT a, b, t, levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), (NULL, 'a', NULL), ('a', 'a', NULL) AS v(a, b, t);

SELECT a, b, t, levenshtein(a, b, t) FROM (SELECT * FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL) AS v(a, b, t)) WHERE levenshtein(a, b, t) IS NOT NULL;

SELECT levenshtein('ab', 'ba', NULL), levenshtein('ab', 'ba', CAST(NULL AS INT));

CREATE TABLE lv (a STRING, b STRING, t INT) USING parquet;

INSERT INTO lv VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1), ('a', 'a', NULL);

SELECT a, b, t, levenshtein(a, b, t) FROM lv;

SELECT max(levenshtein(a, b, t)) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t);

SELECT levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t) ORDER BY 1;

SELECT levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t) LIMIT 1;

SELECT v.a, levenshtein(v.a, v.b, t) FROM VALUES ('ab', 'ba', NULL) AS v(a, b, t) JOIN VALUES ('ab') AS w(a) ON v.a = w.a;

SELECT levenshtein(a, 'ba', length(a) - 1) FROM VALUES ('ab'), (NULL) v(a);

SELECT levenshtein(string(id), 'ba', if(id > 1, 5, NULL)) FROM range(4);

CREATE TABLE lt (id INT, k INT, b INT, v STRING) USING parquet;

CREATE TABLE lu (id INT, b INT, w STRING) USING parquet;

SELECT sum(a) OVER w, sum(a) OVER W FROM VALUES (1), (2) t(a) WINDOW w AS (ORDER BY a), W AS (ORDER BY a DESC);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) join e;

SELECT * FROM lt JOIN lu b USING (id) WHERE b.id = 1;

SELECT * FROM lt JOIN lu b USING (id) WHERE b.id IN (SELECT 1);

SELECT transform(a, x -> 1) FROM VALUES (NULL) t(a);

SELECT filter(a, x -> true) FROM VALUES (NULL) t(a);

SELECT exists(a, x -> true) FROM VALUES (NULL) t(a);

SELECT transform(NULL, x -> 1);

SELECT aggregate(a, 0, (x, y) -> 1) FROM VALUES (NULL) t(a);

INSERT INTO lt PARTITION (id = 1) (k) (5);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) left AS e;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) join AS e JOIN VALUES (1) u(y) ON y = e;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e JOIN VALUES (1) u(y) ON y = e;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e CROSS JOIN VALUES (1) u(y);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e LEFT JOIN VALUES (1) u(y) ON true;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e, VALUES (1) u(y);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e, y;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f e NATURAL JOIN VALUES (1) u(y);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f JOIN VALUES (1) u(y);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f left WHERE left = 1;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) JOIN VALUES (1) u(y);

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) left e;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) join AS e;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) join;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) where e WHERE e = 1;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) where e > 1;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) order by x;

SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e LATERAL VIEW explode(r) join g;

SELECT * FROM (SELECT * FROM VALUES (1, array(1, 2)) t(x, r) LATERAL VIEW explode(r) f AS e) q JOIN VALUES (1) u(y) ON y = e;
