-- @matrix spark.sql.ansi.enabled=false,true
-- operands that would raise and that Spark never evaluates: right(x, <= 0), IS NULL of a not nullable string cast,
-- a failing constant in a conditional, conditionals with equal branches; array_insert's argument types

-- @setup
CREATE TABLE d6 (id INT, s STRING, d DECIMAL(10,0), f DECIMAL(10,0), tn TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO d6 VALUES (0, 'x', 1, 0, TIMESTAMP_NTZ'2024-01-01 00:00:00'), (1, '2', 1, 3, NULL);

SELECT right(CAST(concat('a', id) <=> 1 AS STRING), -1) FROM range(1);

SELECT right(CAST(concat('a', id) <=> 1 AS STRING), -1) FROM d6;

SELECT right(CAST(concat('a', id) <=> 1 AS STRING), 0) FROM d6;

SELECT if(endswith(split(CAST(id AS STRING), ',')[3], regexp_extract('0', '', 3)), 1, 2) FROM range(1);

SELECT if(endswith(split(CAST(id AS STRING), ',')[3], regexp_extract('0', '', 3)), 1, 2) FROM d6;

SELECT endswith(get(split(CAST(id AS STRING), ','), 3), regexp_extract('0', '', 3)) FROM range(1);

SELECT endswith(get(split(CAST(id AS STRING), ','), 3), regexp_extract('0', '', 3)) FROM d6;

SELECT CASE id WHEN (-CAST(id - 2147483648 AS INT)) THEN array(id) ELSE array(id) END FROM d6;

SELECT if(1 / id > 0, id, id) FROM d6;

SELECT CASE pmod(1, id) WHEN nullif(id, id) THEN id ELSE NULL END FROM range(1);

SELECT CASE pmod(1, id) WHEN nullif(id, id) THEN id ELSE NULL END FROM d6;

SELECT pmod(1, id) = nullif(id, id) FROM d6;

SELECT power(try_cast(s AS DECIMAL(10,2)), mod(d, f)) || tn FROM VALUES ('x', 1BD, 0D, TIMESTAMP_NTZ '2024-01-01 00:00:00'), ('2', 1BD, 3D, NULL) AS t(s, d, f, tn);

SELECT power(try_cast(s AS DECIMAL(10,2)), mod(d, f)) || tn FROM d6;

SELECT power(try_cast(s AS DECIMAL(10,2)), mod(d, f)) || s FROM d6;

SELECT concat(power(try_cast(s AS DECIMAL(10,2)), mod(d, f)), 'x') FROM d6;

SELECT x FROM (SELECT CAST('12345678901234567890' AS DECIMAL(38,0)) AS d, id AS x FROM range(2)) WHERE isnull(string(equal_null(CAST(d AS SMALLINT), x)));

SELECT isnull(string(equal_null(CAST(concat('a', id) AS INT), id))) FROM d6;

SELECT array_union(array(1), CASE id WHEN (-CAST(id - 2147483648 AS INT)) THEN array(1) ELSE array(1) END) FROM d6;

SELECT array_distinct(CASE id WHEN (-CAST(id - 2147483648 AS INT)) THEN array(1) ELSE array(1) END) FROM d6;

SELECT id, if(contains(get(split(s, ','), id + 1), regexp_extract('0', '', 3)), 1, 2) FROM d6;

SELECT array_insert('a', 5, 5);

SELECT array_insert(5, 5, 5);

SELECT array_insert(map(1, 2), 1, 5);

SELECT array_insert(array('a'), 2, 5);

SELECT array_insert(NULL, 2, 5);

SELECT array_insert(array(1), 'x', 5);

SELECT array_insert(array(1), 1.5, 5);
