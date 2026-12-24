-- NullType (VOID) arguments of the array functions that take an array and a value (Spark 3.5's NULL_TYPE rule):
-- arrays of INT and of VOID (array(), array(NULL)), a NULL array, and INT / VOID values (a NULL literal or an
-- expression whose type is VOID).

SELECT array_contains(array(1), 1);

SELECT array_contains(array(1), NULL);

SELECT array_contains(array(1), array_min(array()));

SELECT array_contains(array(1), CAST(NULL AS INT));

SELECT array_contains(array(), 1);

SELECT array_contains(array(), NULL);

SELECT array_contains(array(), array_min(array()));

SELECT array_contains(array(), CAST(NULL AS INT));

SELECT array_contains(array(NULL), 1);

SELECT array_contains(array(NULL), NULL);

SELECT array_contains(array(NULL), array_min(array()));

SELECT array_contains(array(NULL), CAST(NULL AS INT));

SELECT array_contains(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_contains(CAST(NULL AS ARRAY<INT>), NULL);

SELECT array_contains(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT array_contains(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_position(array(1), 1);

SELECT array_position(array(1), NULL);

SELECT array_position(array(1), array_min(array()));

SELECT array_position(array(1), CAST(NULL AS INT));

SELECT array_position(array(), 1);

SELECT array_position(array(), NULL);

SELECT array_position(array(), array_min(array()));

SELECT array_position(array(), CAST(NULL AS INT));

SELECT array_position(array(NULL), 1);

SELECT array_position(array(NULL), NULL);

SELECT array_position(array(NULL), array_min(array()));

SELECT array_position(array(NULL), CAST(NULL AS INT));

SELECT array_position(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_position(CAST(NULL AS ARRAY<INT>), NULL);

SELECT array_position(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT array_position(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_remove(array(1), 1);

SELECT array_remove(array(1), NULL);

SELECT array_remove(array(1), array_min(array()));

SELECT array_remove(array(1), CAST(NULL AS INT));

SELECT array_remove(array(), 1);

SELECT array_remove(array(), NULL);

SELECT array_remove(array(), array_min(array()));

SELECT array_remove(array(), CAST(NULL AS INT));

SELECT array_remove(array(NULL), 1);

SELECT array_remove(array(NULL), NULL);

SELECT array_remove(array(NULL), array_min(array()));

SELECT array_remove(array(NULL), CAST(NULL AS INT));

SELECT array_remove(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_remove(CAST(NULL AS ARRAY<INT>), NULL);

SELECT array_remove(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT array_remove(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_append(array(1), 1);

SELECT array_append(array(1), NULL);

SELECT array_append(array(1), array_min(array()));

SELECT array_append(array(1), CAST(NULL AS INT));

SELECT array_append(array(), 1);

SELECT array_append(array(), NULL);

SELECT array_append(array(), array_min(array()));

SELECT array_append(array(), CAST(NULL AS INT));

SELECT array_append(array(NULL), 1);

SELECT array_append(array(NULL), NULL);

SELECT array_append(array(NULL), array_min(array()));

SELECT array_append(array(NULL), CAST(NULL AS INT));

SELECT array_append(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_append(CAST(NULL AS ARRAY<INT>), NULL);

SELECT array_append(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT array_append(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_prepend(array(1), 1);

SELECT array_prepend(array(1), NULL);

SELECT array_prepend(array(1), array_min(array()));

SELECT array_prepend(array(1), CAST(NULL AS INT));

SELECT array_prepend(array(), 1);

SELECT array_prepend(array(), NULL);

SELECT array_prepend(array(), array_min(array()));

SELECT array_prepend(array(), CAST(NULL AS INT));

SELECT array_prepend(array(NULL), 1);

SELECT array_prepend(array(NULL), NULL);

SELECT array_prepend(array(NULL), array_min(array()));

SELECT array_prepend(array(NULL), CAST(NULL AS INT));

SELECT array_prepend(CAST(NULL AS ARRAY<INT>), 1);

SELECT array_prepend(CAST(NULL AS ARRAY<INT>), NULL);

SELECT array_prepend(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT array_prepend(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT element_at(array(1), 1);

SELECT element_at(array(1), NULL);

SELECT element_at(array(1), array_min(array()));

SELECT element_at(array(1), CAST(NULL AS INT));

SELECT element_at(array(), 1);

SELECT element_at(array(), NULL);

SELECT element_at(array(), array_min(array()));

SELECT element_at(array(), CAST(NULL AS INT));

SELECT element_at(array(NULL), 1);

SELECT element_at(array(NULL), NULL);

SELECT element_at(array(NULL), array_min(array()));

SELECT element_at(array(NULL), CAST(NULL AS INT));

SELECT element_at(CAST(NULL AS ARRAY<INT>), 1);

SELECT element_at(CAST(NULL AS ARRAY<INT>), NULL);

SELECT element_at(CAST(NULL AS ARRAY<INT>), array_min(array()));

SELECT element_at(CAST(NULL AS ARRAY<INT>), CAST(NULL AS INT));

SELECT array_insert(array(1), 1, 1);

SELECT array_insert(array(1), 1, NULL);

SELECT array_insert(array(1), 1, array_min(array()));

SELECT array_insert(array(1), 1, CAST(NULL AS INT));

SELECT array_insert(array(), 1, 1);

SELECT array_insert(array(), 1, NULL);

SELECT array_insert(array(), 1, array_min(array()));

SELECT array_insert(array(), 1, CAST(NULL AS INT));

SELECT array_insert(array(NULL), 1, 1);

SELECT array_insert(array(NULL), 1, NULL);

SELECT array_insert(array(NULL), 1, array_min(array()));

SELECT array_insert(array(NULL), 1, CAST(NULL AS INT));

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, 1);

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, NULL);

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, array_min(array()));

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, CAST(NULL AS INT));

SELECT arrays_overlap(array(1), array(1));

SELECT array_union(array(1), array(1));

SELECT array_intersect(array(1), array(1));

SELECT array_except(array(1), array(1));

SELECT arrays_overlap(array(1), array());

SELECT array_union(array(1), array());

SELECT array_intersect(array(1), array());

SELECT array_except(array(1), array());

SELECT arrays_overlap(array(1), array(NULL));

SELECT array_union(array(1), array(NULL));

SELECT array_intersect(array(1), array(NULL));

SELECT array_except(array(1), array(NULL));

SELECT arrays_overlap(array(1), array(array_min(array())));

SELECT array_union(array(1), array(array_min(array())));

SELECT array_intersect(array(1), array(array_min(array())));

SELECT array_except(array(1), array(array_min(array())));

SELECT arrays_overlap(array(), array(1));

SELECT array_union(array(), array(1));

SELECT array_intersect(array(), array(1));

SELECT array_except(array(), array(1));

SELECT arrays_overlap(array(), array());

SELECT array_union(array(), array());

SELECT array_intersect(array(), array());

SELECT array_except(array(), array());

SELECT arrays_overlap(array(), array(NULL));

SELECT array_union(array(), array(NULL));

SELECT array_intersect(array(), array(NULL));

SELECT array_except(array(), array(NULL));

SELECT arrays_overlap(array(), array(array_min(array())));

SELECT array_union(array(), array(array_min(array())));

SELECT array_intersect(array(), array(array_min(array())));

SELECT array_except(array(), array(array_min(array())));

SELECT arrays_overlap(array(NULL), array(1));

SELECT array_union(array(NULL), array(1));

SELECT array_intersect(array(NULL), array(1));

SELECT array_except(array(NULL), array(1));

SELECT arrays_overlap(array(NULL), array());

SELECT array_union(array(NULL), array());

SELECT array_intersect(array(NULL), array());

SELECT array_except(array(NULL), array());

SELECT arrays_overlap(array(NULL), array(NULL));

SELECT array_union(array(NULL), array(NULL));

SELECT array_intersect(array(NULL), array(NULL));

SELECT array_except(array(NULL), array(NULL));

SELECT arrays_overlap(array(NULL), array(array_min(array())));

SELECT array_union(array(NULL), array(array_min(array())));

SELECT array_intersect(array(NULL), array(array_min(array())));

SELECT array_except(array(NULL), array(array_min(array())));

SELECT map_contains_key(map(1, 2), 1);

SELECT map_contains_key(map(1, 2), NULL);

SELECT map_contains_key(map(1, 2), array_min(array()));

SELECT map_contains_key(map(1, 2), CAST(NULL AS INT));

SELECT map_contains_key(map(), 1);

SELECT map_contains_key(map(), NULL);

SELECT map_contains_key(map(), array_min(array()));

SELECT map_contains_key(map(), CAST(NULL AS INT));
