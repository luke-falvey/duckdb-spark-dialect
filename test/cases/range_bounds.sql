-- range() with 2^63 elements or more is empty in Spark 3.5.10 (RangeExec's whole-stage codegen passes
-- numElements.toLong, which wraps negative: every partition gets no row, whatever the partitioning). The dialect
-- emulates it (known_differences.md); just under 2^63 elements the range runs.

SELECT id FROM range(-9223372036854775808L, 0) LIMIT 2;

SELECT id FROM range(-9223372036854775808L, -1) LIMIT 2;

SELECT count(*) FROM range(-9223372036854775808L, 30000);

SELECT approx_count_distinct(cast(concat('s', id) AS binary)) AS n FROM range(-9223372036854775808L, 30000);

SELECT id FROM range(-1, 9223372036854775807L) LIMIT 2;

SELECT id FROM range(0, 9223372036854775807L) LIMIT 2;

SELECT id FROM range(9223372036854775807L, -9223372036854775808L, -1) LIMIT 2;

SELECT id FROM range(-9223372036854775808L, 9223372036854775807L, 2) LIMIT 2;

SELECT id FROM range(-9223372036854775808L, 0, 1, 4) LIMIT 2;

SELECT count(*) FROM range(-9223372036854775808L, -9223372036854775700L);

SELECT count(*) FROM range(5, 5);

SELECT count(*) FROM range(5, 1);

SELECT count(*) FROM range(1, 5, -1);
