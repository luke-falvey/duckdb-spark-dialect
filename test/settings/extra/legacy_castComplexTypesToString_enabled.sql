-- The string form of arrays, maps and structs: {} / [] brackets, NULL elements shown or omitted; nested values,
-- implicit casts to string, empty values, a NULL value and scalars as the negative control

SELECT CAST(array(1, 2, 3) AS STRING), CAST(array(NULL, 1) AS STRING), CAST(array() AS STRING);

SELECT CAST(map(1, 'a', 2, NULL) AS STRING), CAST(map() AS STRING);

SELECT CAST(struct(NULL, 'x', NULL) AS STRING), CAST(named_struct('a', 1) AS STRING);

SELECT CAST(array(array(1, NULL), NULL) AS STRING);

SELECT CAST(map('k', struct(1, NULL)) AS STRING), CAST(array(map(1, NULL)) AS STRING);

SELECT concat('v=', CAST(array(1, NULL) AS STRING)), CAST(CAST(NULL AS ARRAY<INT>) AS STRING);

SELECT CAST(a AS STRING), CAST(s AS STRING) FROM VALUES (array(1, NULL), struct(NULL, 2)) AS t(a, s);

SELECT CAST(1 AS STRING), CAST(1.5 AS STRING), CAST(NULL AS STRING);
