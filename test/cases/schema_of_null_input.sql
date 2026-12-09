-- schema_of_csv / schema_of_json of a foldable NULL string fail Spark's analysis with UNEXPECTED_NULL ("The csv / json
-- must not be null."), also with options and for CAST(NULL AS STRING) (Phase 8 dress-rehearsal sweep: spark_strict
-- returned NULL for schema_of_csv(NULL, map(...))). spark_strict raises it; the lenient dialect returns NULL.

SELECT schema_of_csv(NULL);

SELECT schema_of_csv(NULL, map('sep', ','));

SELECT schema_of_csv(CAST(NULL AS STRING));

SELECT schema_of_csv(CAST(NULL AS STRING), map('sep', ','));

SELECT schema_of_json(NULL);

SELECT schema_of_json(NULL, map('allowNumericLeadingZeros', 'true'));

SELECT schema_of_json(CAST(NULL AS STRING));

SELECT schema_of_json(CAST(NULL AS STRING), map('allowNumericLeadingZeros', 'true'));

SELECT schema_of_csv('1,a'), schema_of_csv('1|2', map('sep', '|')), schema_of_json('{"a":1}'), schema_of_json('[1, 2.5]');

SELECT array_contains(array(1), NULL);

SELECT array_insert(NULL, 1, 2);
