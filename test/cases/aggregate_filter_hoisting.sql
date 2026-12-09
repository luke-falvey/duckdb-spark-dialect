-- An aggregate's FILTER and Spark 3.5's whole-stage HashAggregate: the common subexpressions of all the operator's
-- update expressions are evaluated for every row before any FILTER applies (AggregateCodegenSupport), so an input that
-- raises still raises when it occurs twice there, or once in an aggregate whose update expressions use it twice (avg,
-- stddev, a decimal sum, first / last IGNORE NULLS, corr, max_by's ordering). An operator Spark runs without
-- whole-stage code (an imperative aggregate such as collect_list, a min / max over strings) keeps every FILTER
-- protective. A parquet table, not a VALUES list: Spark evaluates a plan over a LocalRelation early.

-- @setup
CREATE TABLE fh_t (id INT, g STRING, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO fh_t VALUES (1, 'a,b', array(1, 2)), (2, NULL, array(3)), (3, 'c', NULL);

-- ===== once in an aggregate that uses its input once: the FILTER protects =====
SELECT sum(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a, count(*) AS n FROM fh_t;

SELECT min(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT count(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT first(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  first(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS b FROM fh_t;

SELECT max_by(length(split_part(g, ',', 0)), id) FILTER (WHERE id > 100) AS a FROM fh_t;

-- ===== twice among the operator's aggregates: evaluated for every row =====
SELECT sum(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  max(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS b FROM fh_t;

SELECT min(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  max(length(split_part(g, ',', 0))) FILTER (WHERE id > 200) AS b FROM fh_t;

SELECT count(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  count(length(split_part(g, ',', 0))) FILTER (WHERE id > 200) AS b FROM fh_t;

-- only the common part is hoisted: here length(...) is, so its failure raises
SELECT sum(length(split_part(g, ',', 0)) + id) FILTER (WHERE id > 100) AS a,
  max(length(split_part(g, ',', 0)) * 2) FILTER (WHERE id > 100) AS b FROM fh_t;

SELECT id % 2 AS p, sum(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  sum(length(split_part(g, ',', 0))) FILTER (WHERE id > 50) AS b FROM fh_t GROUP BY id % 2 ORDER BY p;

-- ===== an aggregate whose update expressions use its input twice =====
SELECT avg(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT avg(element_at(ai, 0)) FILTER (WHERE id > 100) AS a, avg(id) FILTER (WHERE id > 1) AS b FROM fh_t;

SELECT stddev(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT sum(CAST(length(split_part(g, ',', 0)) AS DECIMAL(10, 2))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT first(length(split_part(g, ',', 0)), true) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT corr(length(split_part(g, ',', 0)), id) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT max_by(id, length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

SELECT regr_avgx(id, length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a FROM fh_t;

-- ===== no whole-stage code for the operator: every FILTER protects =====
SELECT avg(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a, collect_list(id) AS c FROM fh_t;

SELECT sum(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS a,
  max(length(split_part(g, ',', 0))) FILTER (WHERE id > 100) AS b, max(g) AS m FROM fh_t;

SELECT max(split_part(g, ',', 0)) FILTER (WHERE id > 100) AS a, min(split_part(g, ',', 0)) FILTER (WHERE id > 100) AS b
FROM fh_t;

-- ===== no failure: the values are unchanged =====
SELECT sum(id) FILTER (WHERE id > 1) AS a, avg(id * 2) FILTER (WHERE id < 3) AS b, stddev(id + 1) FILTER (WHERE id > 1) AS c,
  max(id) AS d, avg(id * 2) FILTER (WHERE id > 1) AS e FROM fh_t;
