-- date_trunc / trunc under ANSI: a row format is read after the timestamp, a constant one before it

-- @setup
CREATE TABLE dt1(id INT, d DATE, s STRING, f STRING) USING parquet;

-- @setup
INSERT INTO dt1 VALUES (1, DATE'2024-05-17', 'x', 'month'), (2, DATE'2024-05-17', '2024-05-17', 'YEAR'), (3, NULL, NULL, NULL);

-- @setup
SET spark.sql.ansi.enabled=true;

SELECT id, date_trunc(d, s) FROM dt1 ORDER BY id;

SELECT id, date_trunc(d, s) FROM dt1 WHERE id = 2;

SELECT id, date_trunc(f, s) FROM dt1 WHERE id = 2;

SELECT id, date_trunc(f, s) FROM dt1 WHERE id = 1;

SELECT id, date_trunc('nope', s) FROM dt1 WHERE id = 1;

SELECT id, date_trunc(s, s) FROM dt1 WHERE id = 1;

SELECT id, date_trunc(NULL, s) FROM dt1 WHERE id = 1;

SELECT date_trunc('nope', 'x');

SELECT date_trunc(DATE'2024-01-01', 'x');

SELECT id, trunc(s, f) FROM dt1 WHERE id = 1;

SELECT id, trunc(s, 'nope') FROM dt1 WHERE id = 1;

SELECT id, trunc(s, s) FROM dt1 WHERE id = 1;

SELECT id, trunc(s, d) FROM dt1 WHERE id = 1;

SELECT id, trunc(s, NULL) FROM dt1 WHERE id = 1;

SELECT date_trunc(f, s) FROM VALUES ('nope','x') AS t(f, s);

SELECT date_trunc(CAST(id AS STRING), s) FROM dt1 WHERE id = 1;

SELECT date_trunc(id, s) FROM dt1 WHERE id = 1;

SELECT date_trunc(concat(f,'q'), s) FROM dt1 WHERE id = 1;
