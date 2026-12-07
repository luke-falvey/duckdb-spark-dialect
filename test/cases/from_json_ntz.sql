-- from_json / from_csv with TIMESTAMP_NTZ fields over inputs that fold to a constant: a NULL or empty text, a value per row,
-- nested and array fields (regression: the constant-folded NULL input reached the executor with a mistyped vector)

SELECT from_json(NULL, 'a TIMESTAMP_NTZ');

SELECT from_json('', 'a TIMESTAMP_NTZ');

SELECT from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ'), typeof(from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ'));

SELECT from_json(NULL, 'a STRUCT<b: TIMESTAMP_NTZ>'), from_json('', 'a ARRAY<TIMESTAMP_NTZ>');

SELECT from_json('{"a":{"b":"2024-01-02 03:04:05"}}', 'a STRUCT<b: TIMESTAMP_NTZ>'),
       from_json('{"a":["2024-01-02 03:04:05", null]}', 'a ARRAY<TIMESTAMP_NTZ>');

SELECT from_json(j, 'a TIMESTAMP_NTZ') FROM VALUES (''), (CAST(NULL AS STRING)), ('{"a":"2024-01-01 00:00:00"}') t(j);

SELECT from_csv(NULL, 'a TIMESTAMP_NTZ'), from_csv('', 'a TIMESTAMP_NTZ'), from_csv('2024-01-02 03:04:05', 'a TIMESTAMP_NTZ');
