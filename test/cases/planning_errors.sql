-- @matrix spark.sql.ansi.enabled=false,true
-- Errors Spark raises after analysis whatever spark.sql.ansi.enabled says (plan phase 3, runtime-error-other).
-- Rulings: live pyspark 3.5.10 (Spark expert, see the PR).

-- a DISTINCT aggregate over a MAP: IllegalStateException when the physical plan is made
SELECT count(DISTINCT v) FROM VALUES (map('a', 1)), (map('b', 2)) AS t(v);

SELECT count(DISTINCT v) FROM VALUES (map('a', 1)), (CAST(NULL AS MAP<STRING,INT>)) AS t(v);

SELECT k, count(DISTINCT v) FROM VALUES (1, map('a', 1)), (1, map('b', 2)) AS t(k, v) GROUP BY k;

-- over one row Spark's optimizer removes the aggregate first (OptimizeOneRowPlan)
SELECT count(DISTINCT v) FROM VALUES (map('a', 1)) AS t(v);

SELECT count(v) FROM VALUES (map('a', 1)), (map('b', 2)) AS t(v);

-- lag / lead with a NULL offset: "Unsupported factory" when the window runs
SELECT lag(v, CAST(NULL AS INT)) OVER (ORDER BY n) FROM VALUES (1, 2), (2, 3) AS t(n, v);

SELECT lead(v, CAST(NULL AS INT), 0) OVER (ORDER BY n) FROM VALUES (1, 2), (2, 3) AS t(n, v);

SELECT lag(v, 1) OVER (ORDER BY n) FROM VALUES (1, 2), (2, 3) AS t(n, v);

-- hll_sketch_agg: lgConfigK between 4 and 21; hll_union / hll_union_agg of different lgConfigK values
SELECT hll_sketch_estimate(hll_sketch_agg(col, 1)) FROM VALUES (1), (2) AS tab(col);

SELECT hll_sketch_estimate(hll_sketch_agg(col, 22)) FROM VALUES (1), (2) AS tab(col);

SELECT hll_sketch_estimate(hll_sketch_agg(col, CAST(NULL AS INT))) FROM VALUES (1), (2) AS tab(col);

SELECT hll_sketch_estimate(hll_sketch_agg(col, 4)), hll_sketch_estimate(hll_sketch_agg(col, 21)) FROM VALUES (1), (2), (2) AS tab(col);

SELECT hll_sketch_estimate(hll_union_agg(sketch)) FROM (SELECT hll_sketch_agg(col) AS sketch FROM VALUES (1) tab(col) UNION ALL SELECT hll_sketch_agg(col, 20) AS sketch FROM VALUES (2) tab(col));

SELECT hll_sketch_estimate(hll_union_agg(sketch, false)) FROM (SELECT hll_sketch_agg(col, 12) AS sketch FROM VALUES (1) tab(col) UNION ALL SELECT hll_sketch_agg(col, 20) AS sketch FROM VALUES (2) tab(col));

SELECT hll_sketch_estimate(hll_union_agg(sketch, true)) FROM (SELECT hll_sketch_agg(col) AS sketch FROM VALUES (1) tab(col) UNION ALL SELECT hll_sketch_agg(col, 20) AS sketch FROM VALUES (2) tab(col));

SELECT hll_sketch_estimate(hll_union_agg(sketch)) FROM (SELECT hll_sketch_agg(col, 20) AS sketch FROM VALUES (1) tab(col) UNION ALL SELECT hll_sketch_agg(col, 20) AS sketch FROM VALUES (2) tab(col));

SELECT hll_sketch_estimate(hll_union(hll_sketch_agg(a), hll_sketch_agg(b, 5))) FROM VALUES (1, 2) AS t(a, b);

SELECT hll_sketch_estimate(hll_union(hll_sketch_agg(a), hll_sketch_agg(b, 5), true)) FROM VALUES (1, 2) AS t(a, b);

-- java.time's ZoneId.of is case-sensitive
SELECT from_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'utc');

SELECT to_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'america/los_angeles');

SELECT from_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'UTC');

-- schema_of_json: Jackson requires a separator after a number
SELECT schema_of_json('2024-01-01');

SELECT schema_of_json('1'), schema_of_json('[1, 2.5]'), schema_of_json('{"a": -1e3}');

-- xpath (a node list) of an expression that is a number or a string
SELECT xpath('<a><b>b1</b><b>b2</b></a>', '1');

SELECT xpath('<a><b>b1</b><b>b2</b></a>', 'count(a/b)');

SELECT xpath('<a><b>b1</b><b>b2</b></a>', 'a/b/text()');
