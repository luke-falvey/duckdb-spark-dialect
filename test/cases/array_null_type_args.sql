-- NullType (VOID) arguments of the array membership functions, written as a NULL literal or produced by an
-- expression (array_min(array()) is VOID): Spark's DATATYPE_MISMATCH.NULL_TYPE where the function rejects it.
CREATE TEMPORARY VIEW an AS SELECT * FROM VALUES (1, array(1, 2, NULL)), (2, array(3)), (3, NULL) AS an(id, ai);

SELECT array_contains(array(1), array_min(array()));

SELECT array_contains(array(1), array_max(array()));

SELECT array_contains(array_min(array(array())), 1);

SELECT array_contains(array(1), element_at(array(), 1));

SELECT array_contains(array(1), CAST(NULL AS INT));

SELECT array_contains(array(), 1);

SELECT id, array_contains(ai, array_min(array())) FROM an ORDER BY id;

SELECT id FROM an WHERE array_contains(ai, array_min(array())) OR id > 1 ORDER BY id;

SELECT array_position(array(1), array_min(array()));

SELECT array_remove(array(1), array_max(array()));

SELECT array_append(array(1), array_min(array()));

SELECT array_prepend(array(1), array_min(array()));

SELECT arrays_overlap(array(1), array(array_min(array())));

SELECT array_contains(array(1), if(false, 1, NULL));
