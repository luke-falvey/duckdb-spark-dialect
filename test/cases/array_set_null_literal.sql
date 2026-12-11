-- ArrayUnion / ArrayIntersect / ArrayExcept / ArraysOverlap are NullIntolerant (ArrayBinaryLike, v3.5.10
-- collectionOperations.scala): with a NULL literal input, also cast, NullPropagation makes the call NULL before the other
-- input is evaluated, so a failing array_insert there raises nothing. A nested array call bound once through invoke
-- would evaluate it first. Live 3.5.10, parquet tables; conf-fuzz seed 9171.

-- @setup
CREATE TABLE asn (id INT, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO asn VALUES (1, array(1, 2)), (2, NULL), (3, array());

SELECT id, arrays_overlap(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, arrays_overlap(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM asn ORDER BY id;

SELECT id, arrays_overlap(ai, CAST(NULL AS ARRAY<BIGINT>)) FROM asn ORDER BY id;

SELECT id, arrays_overlap(array_insert(ai, 0, 0), array(1)) FROM asn ORDER BY id;

SELECT id, array_union(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, array_union(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM asn ORDER BY id;

SELECT id, array_union(ai, CAST(NULL AS ARRAY<BIGINT>)) FROM asn ORDER BY id;

SELECT id, array_union(array_insert(ai, 0, 0), array(1)) FROM asn ORDER BY id;

SELECT id, array_intersect(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, array_intersect(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM asn ORDER BY id;

SELECT id, array_intersect(ai, CAST(NULL AS ARRAY<BIGINT>)) FROM asn ORDER BY id;

SELECT id, array_intersect(array_insert(ai, 0, 0), array(1)) FROM asn ORDER BY id;

SELECT id, array_except(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, array_except(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM asn ORDER BY id;

SELECT id, array_except(ai, CAST(NULL AS ARRAY<BIGINT>)) FROM asn ORDER BY id;

SELECT id, array_except(array_insert(ai, 0, 0), array(1)) FROM asn ORDER BY id;

SELECT id, if(arrays_overlap(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)), 1, 2) FROM asn ORDER BY id;

SELECT id, array_union(array_insert(array_insert(ai, 1, 9), 0, 0), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, array_union(array_insert(ai, 1, 9), CAST(NULL AS ARRAY<INT>)) FROM asn ORDER BY id;

SELECT id, arrays_overlap(array_insert(ai, 1, 9), array(9)) FROM asn ORDER BY id;

SELECT id, array_position(array_insert(ai, 0, 0), CAST(NULL AS INT)) FROM asn ORDER BY id;

SELECT id, slice(array_insert(ai, 0, 0), CAST(NULL AS INT), 1) FROM asn ORDER BY id;
