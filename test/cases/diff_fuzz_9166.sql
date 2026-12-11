-- differential seed 9166: count(e) of a non-nullable e is count(1) (NullPropagation), and IsNull / IsNotNull of it
-- folds, so e is never evaluated. MapFilter / ArrayFilter / ArrayDistinct / ArrayCompact are nullable only as their
-- argument: map_filter(map(vc, ...), f) over a NULL vc never builds the map (NULL_MAP_KEY). Over tables; live 3.5.10.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE df66_u (i INT, s STRING, vc STRING, a INT, arr ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO df66_u VALUES (1, 'abc', 'x', 1, array(1, NULL)), (7, 'q', NULL, 2, NULL), (3, NULL, NULL, NULL, array(3));

SELECT count(map_filter(map(vc, a), (k, v) -> v > 0)) FROM df66_u;

SELECT count(CASE 7 WHEN i THEN map(substring(s, 2), NULL) ELSE map_filter(map(vc, a), (k, v) -> v > 0) END) FROM df66_u;

SELECT i, map_filter(map(vc, a), (k, v) -> v > 0) IS NULL FROM df66_u ORDER BY i;

SELECT i FROM df66_u WHERE map_filter(map(vc, a), (k, v) -> v > 0) IS NOT NULL ORDER BY i;

SELECT count(filter(array(CAST(s AS INT)), x -> x > 0)) FROM df66_u;

SELECT i, array_distinct(array(CAST(s AS INT))) IS NULL, array_compact(array(CAST(s AS INT))) IS NOT NULL FROM df66_u ORDER BY i;

-- nullable as the argument: evaluated
SELECT i, filter(arr, x -> x > 0) IS NULL, array_distinct(arr) IS NULL FROM df66_u ORDER BY i;

SELECT count(map_filter(CASE WHEN i > 5 THEN NULL ELSE map(coalesce(vc, 'z'), a) END, (k, v) -> v > 0)) FROM df66_u;

-- conf-fuzz seed 9166 #3: EqualNullSafe(l, NULL) is IsNull(l) (NullPropagation), so of a non-nullable l (isnotnull(..))
-- it folds and l's raising operand is never evaluated
-- @setup
CREATE TABLE df66_p (id INT, i INT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO df66_p VALUES (1, 0, true), (2, 3, false), (3, NULL, NULL);

SELECT b FROM df66_p WHERE isnotnull(pmod(id, i)) IS DISTINCT FROM NULL GROUP BY b ORDER BY b;

SELECT b FROM df66_p WHERE isnotnull(pmod(id, i)) IS NOT DISTINCT FROM NULL GROUP BY b ORDER BY b;

SELECT id, isnull(id div i) <=> NULL, NULL <=> isnotnull(id div i) FROM df66_p ORDER BY id;

-- a nullable operand is evaluated
SELECT id, (id div i) <=> NULL FROM df66_p WHERE i <> 0 ORDER BY id;

-- conf-fuzz seed 9166 #6: timestamp_seconds of a DOUBLE is (d * 1e6).toLong, NULL for NaN / Infinity; every value
-- that does not saturate matches (a saturated one is the long range's instant, DuckDB's infinity: the
-- timestamp-extreme-instants known difference, coordinator ruling)
SELECT CAST(timestamp_seconds(CAST(1.2e11 AS DOUBLE)) AS STRING), CAST(timestamp_seconds(CAST(-1.2e11 AS DOUBLE)) AS STRING), CAST(timestamp_seconds(CAST(1.5 AS DOUBLE)) AS STRING), CAST(timestamp_seconds(CAST(-0.0000015 AS DOUBLE)) AS STRING);

SELECT CAST(timestamp_seconds(CAST('NaN' AS DOUBLE)) AS STRING), CAST(timestamp_seconds(CAST('Infinity' AS FLOAT)) AS STRING);

SELECT id, CAST(timestamp_seconds(CAST(id AS DOUBLE) * 1e10) AS STRING) FROM df66_p ORDER BY id;
