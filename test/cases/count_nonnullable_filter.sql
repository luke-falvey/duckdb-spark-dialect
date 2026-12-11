-- count(x) FILTER (WHERE c) of an x Spark declares not nullable is count(1) FILTER (WHERE c) (NullPropagation, before
-- the aggregate is planned): x is never evaluated, a map with a NULL key raises nothing. The dialect computes a
-- filtered aggregate's argument as CASE WHEN c THEN x END (FilteredAggregateInputsPlan), which hid x from the count
-- fold for anything but map(...) itself. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cnf_t (id INT, vc STRING, x INT) USING parquet;

-- @setup
INSERT INTO cnf_t VALUES (1, 'a', 0), (2, NULL, 1), (3, 'b', 2), (4, NULL, 0);

-- @setup
CREATE TABLE cnf_b (id INT, b BINARY) USING parquet;

-- @setup
INSERT INTO cnf_b VALUES (1, X'01'), (2, X'02');

SELECT count(map_filter(map(vc, 1), (x, v) -> v IS NULL)) FILTER (WHERE id > 2) FROM cnf_t;

SELECT count(map(vc, 1)) FILTER (WHERE id > 2) FROM cnf_t;

SELECT count(map_from_arrays(array(vc), array(1))) FILTER (WHERE id > 1) FROM cnf_t;

SELECT count(map_filter(map(vc, 1), (k, v) -> v > 0)) FILTER (WHERE id > 2), count(*) FROM cnf_t;

SELECT count(hash(1 DIV x)) FILTER (WHERE id > 2) FROM cnf_t;

SELECT count(map_filter(map(vc, 1), (k, v) -> v IS NULL)) FILTER (WHERE id > 2), sum(id) FILTER (WHERE id > 1) FROM cnf_t;

SELECT id % 2, count(transform_values(map(vc, 1), (k, v) -> v)) FILTER (WHERE x > 0) AS c FROM cnf_t GROUP BY id % 2 ORDER BY 1;

SELECT count(DISTINCT map_filter(map(vc, 1), (k, v) -> v IS NULL)) FILTER (WHERE id > 2) FROM cnf_t;

SELECT count(1 DIV x) FILTER (WHERE x > 0) FROM cnf_t;

-- the count(1) has no argument for Spark's whole-stage common subexpressions: the other aggregates' FILTER protects
SELECT count(hash(1 DIV x)) FILTER (WHERE x > 0), max(1 DIV x) FILTER (WHERE x > 0) FROM cnf_t;

SELECT count(map(1 DIV x, 1)) FILTER (WHERE x > 0), sum(1 DIV x) FILTER (WHERE x > 0) FROM cnf_t;

SELECT count(hash(1 DIV x)) FILTER (WHERE x > 0), count(hash(1 DIV x)) FILTER (WHERE x > 1) FROM cnf_t;

-- deterministic for Spark though volatile to DuckDB (aes_encrypt): the count still folds, the key never computed
SELECT count(map(aes_encrypt(b, 'short'), 1)) FROM cnf_b;

SELECT count(map(aes_encrypt(b, 'short'), 1)) FILTER (WHERE id > 1) FROM cnf_b;
