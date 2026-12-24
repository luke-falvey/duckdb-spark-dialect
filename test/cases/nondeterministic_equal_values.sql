-- A Nondeterministic value (spark_partition_id(), input_file_name(), reflect, rand) is never folded by Spark's
-- ConstantFolding, so an If / CaseWhen with it as one value and its value as a literal for the other keeps its
-- condition (the raising regexp_extract below), in either order (re-review of round 28, live 3.5.10).

-- @setup
CREATE TABLE nev_t (s STRING) USING parquet;

-- @setup
INSERT INTO nev_t VALUES ('a');

SELECT if(regexp_extract(s, '(a)', 5) = '', 0, spark_partition_id()) FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', spark_partition_id(), 0) FROM nev_t;

SELECT CASE WHEN regexp_extract(s, '(a)', 5) = '' THEN 0 ELSE spark_partition_id() END FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 0, spark_partition_id() + 0) FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', '', input_file_name()) FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', input_file_name(), '') FROM nev_t;

SELECT CASE WHEN regexp_extract(s, '(a)', 5) = '' THEN '' ELSE input_file_name() END FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', '0', reflect('java.lang.String', 'valueOf', 0)) FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', reflect('java.lang.String', 'valueOf', 0), '0') FROM nev_t;

SELECT CASE WHEN regexp_extract(s, '(a)', 5) = '' THEN '0' ELSE reflect('java.lang.String', 'valueOf', 0) END FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 2.0D, rand(1) + 2.0D) FROM nev_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 0, 0) FROM nev_t;
