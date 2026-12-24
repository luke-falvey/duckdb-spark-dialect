-- Conf-fuzz findings (seed 9159): expressions Spark 3.5 never evaluates.
-- 9159-1: BooleanSimplification makes x AND false false and x OR true true whatever x is (a nondeterministic or failing
-- x too), so a CASE / If whose values become equal is that value and its condition (abs(INT_MIN) under ANSI) is never
-- evaluated. A parquet table, not a VALUES list (ConvertToLocalRelation evaluates a LocalRelation's plan early).

-- @setup
CREATE TABLE s59_t (id INT, ai ARRAY<INT>, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO s59_t VALUES (1, array(1, -2147483648), true), (2, array(3), NULL), (3, NULL, false);

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN false ELSE (b AND false) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN true ELSE (b OR true) END FROM s59_t ORDER BY id;

SELECT id, if(array_contains(transform(ai, x -> abs(x)), 0), false, false AND b) FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN (b AND false) ELSE false END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN (id > 0 AND false) ELSE (b AND false) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN NULL ELSE (b AND false) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN false ELSE (b AND NOT true) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN false ELSE (rand() > 2 AND false) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN 1 ELSE CAST(b AND false AS INT) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN false ELSE ((b AND false) OR (b AND false)) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN true ELSE (b IS NULL OR true) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN b ELSE (b AND true) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN b ELSE (false OR b) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN b ELSE (b AND (id > 0 OR true)) END FROM s59_t ORDER BY id;

SELECT id, CASE WHEN array_contains(transform(ai, x -> abs(x)), 0) THEN false ELSE (b AND CAST(NULL AS BOOLEAN)) END FROM s59_t ORDER BY id;

SELECT id, (b AND false), (b OR true), (b AND true), (false OR b) FROM s59_t ORDER BY id;

-- 9159-4: ImplicitTypeCasts takes a NullType argument of an ExpectsInputTypes call that does no general implicit
-- casting (timestamp_seconds, date_add, unix_date, size, ...) as a NULL literal of the input type, so array()[-1]
-- (INVALID_ARRAY_INDEX under ANSI) is never evaluated; the ImplicitCastInputTypes calls (abs, sqrt, add_months,
-- make_date, CAST) cast it and raise. Spark names the column from the analyzed call (timestamp_seconds(NULL)); the
-- dialect names it as written (known_differences), so these are aliased.

SELECT timestamp_seconds(array()[-1]) AS v;

SELECT timestamp_millis(array()[-1]) AS v;

SELECT timestamp_micros(array()[-1]) AS v;

SELECT timestamp_seconds(array(NULL)[-1]) AS v;

SELECT timestamp_seconds(element_at(array(), 5)) AS v;

SELECT date_add(DATE'2024-01-01', array()[-1]) AS v;

SELECT date_add(array()[-1], 1) AS v;

SELECT date_sub(DATE'2024-01-01', array()[-1]) AS v;

SELECT dateadd(DATE'2024-01-01', array()[-1]) AS v;

SELECT date_add(DATE'2024-01-01', element_at(array(), 5)) AS v;

SELECT date_add(DATE'2024-01-01', raise_error('boom')) AS v;

SELECT date_add(DATE'2024-01-01', if(rand() > 2, NULL, NULL)) AS v;

SELECT unix_date(array()[-1]) AS v;

SELECT unix_seconds(array()[-1]) AS v;

SELECT unix_millis(array()[-1]) AS v;

SELECT unix_micros(array()[-1]) AS v;

SELECT unix_timestamp(array()[-1]) AS v;

SELECT bit_count(array()[-1]) AS v;

SELECT size(array()[-1]) AS v;

SELECT cardinality(array()[-1]) AS v;

SELECT soundex(array()[-1]) AS v;

SELECT array()[-1];

SELECT abs(array()[-1]);

SELECT sqrt(array()[-1]);

SELECT add_months(DATE'2024-01-01', array()[-1]);

SELECT make_date(2024, 1, array()[-1]);

SELECT CAST(array()[-1] AS INT);

SELECT coalesce(array()[-1], 1);

SELECT array()[-1] + 1;

SELECT id, timestamp_seconds(array()[-1]) AS v1, date_add(DATE'2024-01-01', array()[id]) AS v2 FROM s59_t ORDER BY id;

-- Review: BooleanSimplification sees a literal only where ConstantFolding made one, never a Nondeterministic call
-- (spark_partition_id(), input_file_name()); a macro's own test of the argument (get_json_object's starts_with,
-- regexp_substr's / regexp_instr's regexp_matches) is not a call Spark pushes into; Like is pushed into (its escape
-- character is not a child); ToTimestamp's format is a StringType input too.

-- @setup
CREATE TABLE s59b_t (s STRING, b BOOLEAN, j STRING) USING parquet;

-- @setup
INSERT INTO s59b_t VALUES ('a', true, '{"x": 1}');

SELECT if(regexp_extract(s, '(a)', 5) = '', false, b AND spark_partition_id() > 5) FROM s59b_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', false, b AND input_file_name() = 'x') FROM s59b_t;

SELECT get_json_object(j, if(regexp_extract(s, '(a)', 5) = '', 'x', 'y')) FROM s59b_t;

SELECT regexp_substr(if(regexp_extract(s, '(a)', 5) = '', 'a', 'b'), 'z') FROM s59b_t;

SELECT regexp_instr(if(regexp_extract(s, '(a)', 5) = '', 'a', 'b'), 'z') FROM s59b_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 'a', 'b') LIKE 'z' FROM s59b_t;

SELECT unix_timestamp(s, raise_error('boom')) AS v FROM s59b_t;

SELECT to_unix_timestamp(s, raise_error('boom')) AS v FROM s59b_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', false, b AND reflect('java.lang.String', 'valueOf', 1) = 'x') FROM s59b_t;

SELECT sum(1) OVER (PARTITION BY spark_partition_id()) AS v FROM s59b_t;

SELECT rank() OVER (ORDER BY spark_partition_id(), s) AS v FROM s59b_t;

SELECT get_json_object(input_file_name(), '$.a') AS v FROM s59b_t;

SELECT spark_partition_id() AS p, count(*) AS c FROM s59b_t GROUP BY spark_partition_id();
