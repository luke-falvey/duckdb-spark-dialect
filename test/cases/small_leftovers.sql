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

SELECT levenshtein('kitten', 'sitting', CAST(NULL AS INT)) FROM VALUES (1) t(a);

SELECT levenshtein('kitten', 'sitting', NULL) FROM VALUES (1) t(a);

SELECT levenshtein('kitten', 'sitting', NULL);

SELECT levenshtein('kitten', 'kitten', CAST(NULL AS INT)) FROM VALUES (1) t(a);

SELECT levenshtein(a, 'sitting', CAST(NULL AS INT)) FROM VALUES ('b') t(a);

SELECT levenshtein(a, 'sitting', NULL) FROM VALUES ('b') t(a);

SELECT levenshtein('kitten', 'sitting', NULL), id FROM range(1);

SELECT levenshtein(a, 'sitting', NULL) FROM VALUES ('b') t(a) WHERE a > 'a';

SELECT levenshtein(a, 'sitting', NULL) FROM (SELECT concat(a, a) AS a FROM VALUES ('b') t(a));

SELECT array_sort(NULL);

SELECT array_sort(CAST(NULL AS ARRAY<INT>));

SELECT array_sort(a) FROM VALUES (NULL), (array(2, 1)) t(a);

SELECT a FROM VALUES ('b') t(a) WHERE levenshtein(a, 'sitting', NULL) IS NULL;

SELECT levenshtein(a, 'sitting', NULL), count(*) FROM VALUES ('b') t(a) GROUP BY levenshtein(a, 'sitting', NULL);

SELECT levenshtein(a, 'sitting', NULL) FROM VALUES ('b') t(a) GROUP BY a;

SELECT max(levenshtein(a, 'sitting', NULL)) FROM VALUES ('b') t(a);

SELECT levenshtein(a, 'sitting', NULL) AS x FROM VALUES ('b') t(a) ORDER BY x;

SELECT levenshtein(a, 'sitting', 1 + NULL) FROM VALUES ('b') t(a);

SELECT coalesce(levenshtein('a', 'b', NULL), 9) FROM VALUES (1) t(a) JOIN VALUES (1) u(b);

SELECT levenshtein(a, 'sitting', NULL) FROM (SELECT 'b' AS a);

SELECT levenshtein(a, 'sitting', t) FROM (SELECT 'b' AS a, CAST(NULL AS INT) AS t);

SELECT levenshtein(a, 'sitting', t) FROM VALUES ('b', CAST(NULL AS INT)) q(a, t);

SELECT levenshtein(a, 'b', NULL) FROM VALUES ('b') t(a) LIMIT 1;

SELECT levenshtein(a, 'c', NULL) FROM VALUES ('b') t(a) UNION ALL SELECT levenshtein('a', 'b', NULL);

SELECT transform(a, x -> 1) FROM VALUES (array()), (NULL) t(a);

SELECT transform(a, x -> 1) FROM VALUES (array(1)), (NULL) t(a);

SELECT transform(a, x -> x) FROM VALUES (NULL) t(a);

SELECT transform(a.b, x -> 1) FROM VALUES (named_struct('b', NULL)) t(a);

SELECT aggregate(a, 0, (s, x) -> s) FROM VALUES (NULL) t(a);

SELECT zip_with(a, array(1), (x, y) -> y) FROM VALUES (NULL) t(a);

SELECT zip_with(array(1), a, (x, y) -> x) FROM VALUES (NULL) t(a);

SELECT array_sort(a, (x, y) -> 0) FROM VALUES (NULL) t(a);

SELECT array_sort(a) FROM VALUES (NULL) t(a);

SELECT filter(a, x -> true), exists(a, x -> true), forall(a, x -> true) FROM VALUES (NULL) t(a);

SELECT map_filter(a, (k, v) -> true) FROM VALUES (NULL) t(a);

SELECT transform_keys(m, (k, v) -> k + 1) FROM VALUES (map(1, 2)) t(m);

SELECT transform(arr, x -> x + 1) FROM VALUES (array(1, 2)) t(arr) GROUP BY arr;

SELECT transform(arr, x -> x + 1) AS q FROM VALUES (array(1, 2)) t(arr) ORDER BY transform(arr, x -> x + 1);

SELECT k, max(v) AS m FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (3) u(z) WHERE z = m);

SELECT k, max(v) AS m FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING m IN (SELECT z FROM VALUES (3) u(z));

SELECT k, max(v) + 1 AS m FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING m > (SELECT min(z) FROM VALUES (4) u(z));

SELECT k, max(v) AS z FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (3) u(z) WHERE z = 3);

SELECT k AS kk, count(*) AS c FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1) u(z) WHERE z = kk);

SELECT a.id FROM VALUES (1), (2) a(id) JOIN VALUES (1), (2) b(id) USING (id) WHERE b.id IN (SELECT 1);

SELECT a.id FROM VALUES (1), (2) a(id) LEFT JOIN VALUES (1) b(id) USING (id) WHERE b.id IN (SELECT 1) OR b.id IS NULL;

SELECT id FROM VALUES (1), (2) a(id) LEFT JOIN VALUES (1) b(id) USING (id) WHERE b.id NOT IN (SELECT 2);

SELECT id FROM VALUES (1), (2) a(id) FULL JOIN VALUES (1), (3) b(id) USING (id) WHERE a.id IN (SELECT b.id) ORDER BY id;

SELECT CASE WHEN a > 0 THEN 1 ELSE 1 END, CASE WHEN 1/0 > 0 THEN a ELSE a END FROM VALUES (1) t(a);

SELECT CASE WHEN a > 0 THEN a IN (SELECT 1) END FROM VALUES (1), (-1) t(a);

SELECT IF(a > 0, a IN (SELECT 1), a IN (SELECT 1)) AS r, a FROM VALUES (1), (-1), (NULL) t(a) ORDER BY a;

SELECT sum(id) OVER (W ROWS 1 PRECEDING), sum(id) OVER w FROM range(4) WINDOW w AS (ORDER BY id), W AS (ORDER BY id DESC);

SELECT id AS window, sum(id) OVER w FROM range(4) WINDOW w AS (ORDER BY id), W AS (ORDER BY id DESC);

SELECT sum(id) OVER w AS w, max(id) OVER W AS W FROM range(4) WINDOW w AS (ORDER BY id), W AS (ORDER BY id DESC);

SELECT sum(id) OVER `W` FROM range(4) WINDOW `w` AS (ORDER BY id), `W` AS (ORDER BY id DESC);

SELECT (SELECT max(s) FROM (SELECT sum(id) OVER W AS s FROM range(4) WINDOW w AS (ORDER BY id), W AS (ORDER BY id DESC)));

SELECT x, sum(x) OVER W FROM VALUES (1), (2) t(x) WINDOW w AS (ORDER BY x) UNION ALL SELECT x, sum(x) OVER W FROM VALUES (1), (2) t(x) WINDOW w AS (ORDER BY x), W AS (ORDER BY x DESC);

SELECT sum(DISTINCT a), sum(CAST(b AS DECIMAL(38, 0))), avg(CAST(b AS DECIMAL(38, 2))) FROM VALUES (1, 1), (1, 2), (2, NULL) t(a, b);

SELECT count(DISTINCT a), sum(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0))) FROM VALUES (1), (2) t(a);

SELECT levenshtein('kitten', 'sitting', CAST(NULL AS INT)), levenshtein(a, b, 2) FROM VALUES ('ab', 'cd'), ('ab', 'cde') t(a, b);

SELECT sum(id) OVER w3 FROM range(3) WINDOW w AS (ORDER BY id), w2 AS w, w3 AS w2;

SELECT sum(id) OVER w2 FROM range(3) WINDOW w2 AS w, w AS (ORDER BY id);

SELECT sum(id) OVER w2 FROM range(3) WINDOW w AS (ORDER BY id), w2 AS (w);

SELECT sum(id) OVER w3 FROM range(3) WINDOW w AS (ORDER BY id), w2 AS (w), w3 AS (w2);

SELECT 1 FROM range(3) WINDOW w AS (ORDER BY id), w2 AS nope;

SELECT sum(id) OVER w3 FROM range(3) WINDOW w AS (ORDER BY id), W AS w, w3 AS W;

SELECT sum(id) OVER W FROM range(3) WINDOW w AS (ORDER BY id), W AS w;

SELECT window(window(DATE '2024-01-01', ));

SELECT window(DATE '2024-01-01', );

SELECT abs(1, );

SELECT 'ab' IN ('ab', any('ab', ''));

SELECT sum(id) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND 3 PRECEDING) FROM range(5);

SELECT sum(id) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND 3 PRECEDING) FROM range(5);

SELECT median(rows), percentile(rows, 0.25), percentile(rows, array(0.5, 1.0)) FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '10' MONTH), (INTERVAL '2-3' YEAR TO MONTH) long(rows);

SELECT k, max(v) AS m FROM VALUES (1, 2), (1, 3), (2, 4) t(k, v) GROUP BY k HAVING 3 = (SELECT sum(c) FROM (SELECT z AS c FROM VALUES (1), (2) u(z) WHERE z <= k UNION ALL SELECT z FROM VALUES (1), (2) u(z) WHERE z > k));

SELECT k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = (SELECT max(w) FROM VALUES (1), (2) x(w) WHERE w = k));

SELECT k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT z FROM VALUES (1), (5) u(z) GROUP BY z HAVING z = k);

SELECT k AS z FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT z FROM VALUES (1), (5) u(z) GROUP BY z HAVING z = 5);

SELECT K FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (WITH c AS (SELECT 1 AS z) SELECT z FROM c WHERE z = k);

SELECT k AS q FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1) u(z) JOIN VALUES (2) w(y) ON z = k AND y > z);

SELECT k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING k IN (SELECT z FROM VALUES (1), (2) u(z) WHERE z >= k) ORDER BY k;

SELECT k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING k IN (SELECT k FROM VALUES (1), (5) u(k)) ORDER BY k;

SELECT k, count(*) AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING (SELECT max(z) FROM VALUES (1), (5) u(z) WHERE z > c) > k;

SELECT t.k FROM VALUES (1, 2), (2, 4) t(k, v) JOIN VALUES (1) s(k) ON t.k = s.k GROUP BY t.k HAVING EXISTS (SELECT 1 FROM VALUES (1) u(z) WHERE z = t.k);

SELECT k FROM (SELECT 1 AS k) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1) u(z) WHERE z = k);

SELECT k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (WITH c AS (SELECT 1 AS z) SELECT z FROM c WHERE z = k);

SELECT K FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT z FROM VALUES (1) c(z) WHERE z = k);

SELECT K FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT z FROM VALUES (1) c(z) WHERE z = K);

WITH c AS (SELECT 1 AS z) SELECT K FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT z FROM c WHERE z = k);

SELECT k, count(*) AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k, count(1) + 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT k, sum(1) AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k, count(v) AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k, 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k + 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT k + 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k + 1 HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT k, max(v) + 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (3), (5) u(z) WHERE z = c);

SELECT k, max(v) + k AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (3), (5) u(z) WHERE z = c);

SELECT 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY c HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT k + 1 AS c FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY c HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT count(*) AS c FROM VALUES (1, 2), (2, 4) t(k, v) HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT max(v) AS k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = k);

SELECT max(v) AS v FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING v = 2;

SELECT k + 1 AS k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = k);

SELECT count(*) AS c, sum(1) AS s FROM VALUES (1, 2), (NULL, 4) t(k, v) HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c AND z = s);

SELECT max(v) AS m, k + 1 AS k FROM VALUES (1, 2), (2, 4) t(k, v) GROUP BY k HAVING m IN (SELECT z FROM VALUES (2), (4) u(z) WHERE z = 2 * k);

SELECT count(DISTINCT v) AS c FROM VALUES (1, 2), (2, 4) t(k, v) HAVING EXISTS (SELECT 1 FROM VALUES (2), (5) u(z) WHERE z = c);

SELECT count(*) FILTER (WHERE k > 1) AS c FROM VALUES (1, 2), (2, 4) t(k, v) HAVING EXISTS (SELECT 1 FROM VALUES (1), (5) u(z) WHERE z = c);

SELECT window(DATE '2024-01-01', '5 minutes';

SELECT window(DATE '2024-01-01', '5 minutes' is;

SELECT window(DATE '2024-01-01', '5 minutes' FROM range(1);

SELECT window(DATE '2024-01-01';

SELECT session_window(DATE '2024-01-01', '5 minutes';

SELECT abs(1;

SELECT transform(array(1), x -> x;

SELECT cast(1 AS int;

SELECT trim(BOTH FROM 'a';

SELECT position('a' IN 'b';

SELECT extract(DAY FROM DATE '2024-01-01';

SELECT array(1;

SELECT struct(1 AS a;

SELECT count(*;

SELECT if(true, 1, 2;

SELECT date_add(DAY, 1, DATE '2024-01-01';

SELECT timestampadd(DAY, 1, DATE '2024-01-01';

SELECT named_struct('a', 1;

SELECT first(1 IGNORE NULLS;

SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY 1;

SELECT 1 IN (1, 2;

SELECT (1;

SELECT * FROM VALUES (1;

SELECT * FROM (SELECT 1;

SELECT sum(1) OVER (ORDER BY 1;

SELECT * FROM range(3;

SELECT TRANSFORM(1 USING 'cat';

SELECT * FROM VALUES (1) LATERAL VIEW explode(array(1) t;

SELECT map(1, 2;

SELECT overlay('a' PLACING 'b' FROM 1;

SELECT substring('a' FROM 1;

SELECT try_cast(1 AS int;
