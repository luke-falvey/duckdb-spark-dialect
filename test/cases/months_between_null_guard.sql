-- A NULL left operand: Spark computes nothing of the right one, an argument that would raise included. Outside UTC
-- months_between reads its timestamps twice in the dialect (their zone shifts), which is no repeated subexpression.
-- @config spark.sql.session.timeZone=America/Los_Angeles

-- @setup
CREATE TABLE mb_guard USING parquet AS SELECT * FROM VALUES (1, CAST(NULL AS INT), 9223372036854775807L, TIMESTAMP_NTZ'2024-02-29 12:34:56'), (2, NULL, -9223372036854775808L, NULL), (3, 7, 2L, NULL), (4, 5, 3L, TIMESTAMP_NTZ'2024-02-29 12:34:56') AS v(id, a, bi, tn);

SELECT id, a BETWEEN a AND months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard;

SELECT DISTINCT a BETWEEN a AND months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard;

SELECT a BETWEEN a AND months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard EXCEPT SELECT NULL;

SELECT a BETWEEN 1 AND months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard EXCEPT SELECT NULL;

SELECT a <= months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard EXCEPT SELECT NULL;

SELECT a <= months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard INTERSECT SELECT true;

SELECT a <= months_between(timestamp_seconds(bi), tn) AS x FROM mb_guard WHERE a <= months_between(timestamp_seconds(bi), tn) IS NOT NULL;

SELECT a <= unix_millis(timestamp_seconds(bi)) AS x FROM mb_guard EXCEPT SELECT NULL;

SELECT id FROM mb_guard WHERE a BETWEEN a AND months_between(timestamp_seconds(bi), tn);

-- @setup
CREATE TABLE arg_guard USING parquet AS SELECT * FROM VALUES (1, CAST(NULL AS STRING), CAST(NULL AS INT), 0, 'a,b', array(3, 1, 3)), (2, 'a', 1, 1, 'b,a', array(1, 2, 2)) AS v(id, ns, ni, z, s, ar);

SELECT id, ns || lpad(split_part(s, ',', z), 5, '*') AS x FROM arg_guard;

SELECT id, ns || rpad(split_part(s, ',', z), 5) AS x FROM arg_guard;

SELECT id, ns || lpad('q', 5, split_part(s, ',', z)) AS x FROM arg_guard;

SELECT id, ni + regexp_count(split_part(s, ',', z), 'b') AS x FROM arg_guard;

SELECT id, ns = CAST(arrays_overlap(slice(ar, z, 1), ar) AS STRING) AS x FROM arg_guard;

SELECT id, ni + aggregate(ar, size(slice(ar, z, 1)), (a, e) -> a + e) AS x FROM arg_guard;

SELECT id, ni + instr(split_part(s, ',', z), 'a') AS x FROM arg_guard;

SELECT a, sum(a) FILTER (WHERE a <= months_between(timestamp_seconds(bi), tn)) AS x FROM mb_guard GROUP BY a;

SELECT id, ns || CAST(split_part(s, ',', z) BETWEEN 'a' AND 'c' AS STRING) AS x FROM arg_guard;

SELECT id, ns || nullif(split_part(s, ',', z), 'a') AS x FROM arg_guard;

SELECT id, ns || nvl2(split_part(s, ',', z), 'a', 'b') AS x FROM arg_guard;

SELECT id, ns || nvl(split_part(s, ',', z), 'b') AS x FROM arg_guard;

SELECT id, ns || right(split_part(s, ',', z), 1) AS x FROM arg_guard;

SELECT id, ns || left(split_part(s, ',', z), 1) AS x FROM arg_guard;

SELECT id, ns || regexp_substr(split_part(s, ',', z), 'a') AS x FROM arg_guard;

SELECT id, ns || split_part(s, ',', z) || split_part(s, ',', z) AS x FROM arg_guard;

SELECT id, ns || element_at(split(split_part(s, ',', z), ','), 1) AS x FROM arg_guard;

SELECT id, ni = size(array_append(slice(ar, z, 1), 1)) AS x FROM arg_guard;

SELECT id, ni = size(array_insert(slice(ar, z, 1), 1, 5)) AS x FROM arg_guard;

SELECT id, ni + try_add(size(slice(ar, z, 1)), 1) AS x FROM arg_guard;

SELECT id, ns || y AS x FROM (SELECT id, ns, split_part(s, ',', z) AS y FROM arg_guard);

SELECT id, ns || y || y AS x FROM (SELECT id, ns, split_part(s, ',', z) AS y FROM arg_guard);
