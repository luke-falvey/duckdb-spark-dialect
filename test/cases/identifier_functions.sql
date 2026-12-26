-- IDENTIFIER() and quoted names of table-valued functions; IDENTIFIER() of the database default
SELECT * FROM IDENTIFIER('range')(0, 1);

SELECT id FROM IDENTIFIER('ra' || 'nge')(0, 1);

SELECT id + 1 FROM `range`(3) ORDER BY 1;

SELECT * FROM IDENTIFIER('ex' || 'plode')(array(1));

SELECT * FROM `explode`(array(1, 2)) ORDER BY 1;

SELECT count(*) FROM range(2) JOIN IDENTIFIER('range')(3);

CREATE TABLE default.t14 USING parquet AS SELECT 1 a;

SELECT * FROM IDENTIFIER('default.t14');

SELECT * FROM IDENTIFIER('default' || '.t14');

SELECT * FROM IDENTIFIER('spark_catalog.default.t14');

SELECT IDENTIFIER('t14.a') FROM default.t14;

INSERT INTO IDENTIFIER('default.t14') VALUES (2);

CREATE TABLE IDENTIFIER('default.t15') USING parquet AS SELECT 1 a;

SELECT * FROM default.t15;

DROP TABLE IDENTIFIER('default.t15');

SELECT IDENTIFIER('abs')(-1), IDENTIFIER('a' || 'bs')(-2);
