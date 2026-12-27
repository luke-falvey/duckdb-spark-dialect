-- What Spark's optimizer never evaluates: size(map(...)) over a cast key next to a join, a CASE with equal branches
-- (over VALUES its condition is evaluated first, ConvertToLocalRelation), quoted regex columns in count and coalesce

SELECT size(map(to_timestamp(b.s), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(CAST(b.s AS TIMESTAMP), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(CAST(b.s AS TIMESTAMP_NTZ), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(CAST(b.s AS DATE), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(to_date(b.s), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(to_timestamp(b.s, 'yyyy'), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(to_timestamp_ntz(b.s), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(date(b.s), a.id)), size(map(int(b.s), 1)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(timestamp(b.s), a.id)) FROM VALUES (1), (2) AS a(id) JOIN VALUES (0, 'x'), (1, CAST(NULL AS STRING)) AS b(id, s) ON a.id = b.id + 1;

SELECT size(map(a.st.b, 2)) AS n, if(NULL, a.st.a, a.v) AS x FROM VALUES (1, named_struct('a', 1, 'b', 'x'), 5), (2, named_struct('a', 2, 'b', CAST(NULL AS STRING)), 6) AS a(k, st, v) JOIN VALUES (1), (2) AS b(k) ON a.k = b.k;

SELECT size(map(a.st.b, 2)) AS n, if(a.v > 0, a.st.a, a.v) AS x FROM VALUES (1, named_struct('a', 1, 'b', 'x'), 5), (2, named_struct('a', 2, 'b', CAST(NULL AS STRING)), 6) AS a(k, st, v) JOIN VALUES (1), (2) AS b(k) ON a.k = b.k;

SELECT size(map(a.st.b, 2)) AS n, CASE WHEN false THEN a.st.a ELSE a.v END AS x FROM VALUES (1, named_struct('a', 1, 'b', 'x'), 5), (2, named_struct('a', 2, 'b', CAST(NULL AS STRING)), 6) AS a(k, st, v) JOIN VALUES (1), (2) AS b(k) ON a.k = b.k;

SELECT size(map(a.st.b, 2)) AS n, 1 + if(false, a.st.a, a.v) AS x FROM VALUES (1, named_struct('a', 1, 'b', 'x'), 5), (2, named_struct('a', 2, 'b', CAST(NULL AS STRING)), 6) AS a(k, st, v) JOIN VALUES (1), (2) AS b(k) ON a.k = b.k;

SET spark.sql.parser.quotedRegexColumnNames=true;

SELECT count(`a|b`), count(DISTINCT `a|b`), count(`a.*`), max(`a.*`) FROM VALUES (1, 2), (1, 2), (NULL, 3) t(a, b);

SELECT count(`a|b`) c, b FROM VALUES (1, 2), (1, 2), (NULL, 3) t(a, b) GROUP BY b;

SELECT concat(`a|b`), coalesce(`a|b`), array(`a|b`) FROM VALUES (1, 2), (1, 2), (NULL, 3) t(a, b);

SET spark.sql.parser.quotedRegexColumnNames=false;

SET spark.sql.ansi.enabled=true;

SELECT array_union(array(id), CASE id WHEN (-CAST(id - 2147483648 AS INT)) THEN array(id) ELSE array(id) END) FROM range(1);

SELECT array_distinct(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END) FROM range(1);

SELECT size(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END) FROM range(1);

SET spark.sql.ansi.enabled=false;

SET spark.sql.ansi.enabled=true;

SELECT array_union(array(id), CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END) FROM range(1);

SELECT array_union(array(id), if(CAST(-id - 2147483649 AS INT) > 0, array(id), array(id))) FROM range(1);

SELECT CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END FROM range(1);

SELECT CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END FROM range(1);

SELECT abs(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END) FROM range(1);

SELECT id + CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END FROM range(1);

SELECT array_contains(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END, 0L) FROM range(1);

SELECT concat(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END, array(1L)) FROM range(1);

SELECT upper(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN string(id) ELSE string(id) END) FROM range(1);

SELECT array_sort(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END) FROM range(1);

SELECT id FROM range(1) WHERE CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END = 0;

SELECT sum(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END) FROM range(1);

SELECT named_struct('a', CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id ELSE id END) FROM range(1);

SELECT array_except(array(1L), CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id) ELSE array(id) END) FROM range(1);

SELECT array_distinct(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id, 1L) ELSE array(id, 1L) END) FROM range(1);

SELECT size(array_distinct(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id, 1L) ELSE array(id, 1L) END)) FROM range(1);

SELECT array_max(CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id, 1L) ELSE array(id, 1L) END) FROM range(1);

SELECT arrays_overlap(array(id), CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN array(id, 1L) ELSE array(id, 1L) END) FROM range(1);

SELECT CASE WHEN CAST(-id - 2147483649 AS INT) > 0 THEN id END FROM range(1);

SET spark.sql.ansi.enabled=false;

SET spark.sql.ansi.enabled=true;

SELECT CASE WHEN (-x) > 0 THEN 1 ELSE 1 END FROM VALUES (-2147483648) t(x);

SELECT array(CASE WHEN (-x) > 0 THEN 1 ELSE 1 END) FROM VALUES (-2147483648) t(x);

SELECT CASE WHEN (-x) > 0 THEN x ELSE x END FROM VALUES (-2147483648) t(x);

SELECT array_union(array(CASE WHEN (-x) > 0 THEN x ELSE x END), array(1)) FROM VALUES (-2147483648) t(x);

SELECT array_distinct(array(CASE WHEN (-x) > 0 THEN x ELSE x END)) FROM VALUES (-2147483648) t(x);

SELECT array_max(array(CASE WHEN (-x) > 0 THEN x ELSE x END)) FROM VALUES (-2147483648) t(x);

SELECT transform(array(1), y -> CASE WHEN (-x) > 0 THEN 1 ELSE 1 END) FROM VALUES (-2147483648) t(x);

SELECT transform(array(1), y -> CASE WHEN (-x) > 0 THEN y ELSE y END) FROM VALUES (-2147483648) t(x);

SELECT concat(array(CASE WHEN (-x) > 0 THEN 1 ELSE 1 END), array(1)) FROM VALUES (-2147483648) t(x);

SELECT array_union(array(CASE WHEN (-x) > 0 THEN 1 ELSE 1 END), array(1)) FROM VALUES (-2147483648) t(x) WHERE x < 0;

SELECT array_union(array(CASE WHEN (-x) > 0 THEN 1 ELSE 1 END), array(1)) FROM VALUES (-2147483648) t(x) JOIN VALUES (1) u(y);

SELECT array_except(array(CASE WHEN (-x) > 0 THEN 1 ELSE 1 END), array(1)) FROM VALUES (-2147483648) t(x);

SELECT array_union(array(CASE x WHEN 1 THEN 1 ELSE 1 END), array(1)) FROM VALUES (-2147483648) t(x);

SET spark.sql.ansi.enabled=false;

SET spark.sql.ansi.enabled=true;

SELECT if((-x) > 0, NULL, NULL) FROM VALUES (-2147483648) t(x);

SELECT 1 FROM VALUES (-2147483648) t(x) WHERE if((-x) > 0, true, true);

SELECT 1 FROM VALUES (-2147483648) t(x) WHERE x < 0 AND if((-x) > 0, x, x) < 1;

SELECT y FROM (SELECT if((-x) > 0, 1, 1) y FROM VALUES (-2147483648) t(x)) WHERE y = 1;

SELECT count(if((-x) > 0, 1, 1)) FROM VALUES (-2147483648) t(x);

SELECT if((-x) > 0, 1, 1) FROM VALUES (-2147483648) t(x) ORDER BY 1;

SELECT x FROM VALUES (-2147483648) t(x) ORDER BY if((-x) > 0, 1, 1);

SELECT if((-x) > 0, 1, 1) FROM VALUES (-2147483648) t(x) LIMIT 1;

SELECT if((-x) > 0, 1, 1), count(*) FROM VALUES (-2147483648) t(x) GROUP BY 1;

SELECT if((-x) > 0, 1, 1) FROM VALUES (-2147483648) t(x) UNION ALL SELECT 2;

SELECT if((-x) > 0, 1, 1), row_number() OVER (ORDER BY x) FROM VALUES (-2147483648) t(x);

WITH c AS (SELECT if((-x) > 0, 1, 1) y FROM VALUES (-2147483648) t(x)) SELECT * FROM c;

SELECT if(regexp_extract(s, '(a)', 3) = 'a', 1, 1) FROM VALUES ('a') t(s);

SELECT t.x FROM VALUES (-2147483648) t(x) JOIN VALUES (1) u(y) ON if((-t.x) > 0, 1, 1) = u.y;

SELECT x, e FROM VALUES (-2147483648) t(x) LATERAL VIEW explode(array(if((-x) > 0, 1, 1))) v AS e;

SET spark.sql.ansi.enabled=false;

SELECT if(regexp_extract(s, '(a)', 3) = 'a', 1, 1) FROM VALUES ('a') t(s);
