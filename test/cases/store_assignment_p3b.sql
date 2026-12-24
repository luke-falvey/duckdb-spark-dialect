-- INSERT store assignment (plan phase 3, types-open-c7): a positional INSERT of a row into a map or struct column of
-- another shape, and Parquet's check of ancient datetimes on write. Rulings: live pyspark 3.5.10 (Spark expert, see
-- the PR).

-- ===== a row into a MAP / a STRUCT of another size: Spark's store assignment error, not DuckDB's cast error =====

-- @setup
CREATE TABLE p3b_m (v MAP<STRING, INT>) USING parquet;

-- @setup
CREATE TABLE p3b_s (v STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
CREATE TABLE p3b_am (v ARRAY<MAP<STRING, INT>>) USING parquet;

INSERT INTO p3b_m VALUES (named_struct('a', 1, 'b', 'x'));

INSERT INTO p3b_m SELECT named_struct('a', 1, 'b', 'x');

INSERT INTO p3b_m VALUES (map('k', 1)), (named_struct('a', 1, 'b', 'x'));

INSERT INTO p3b_s VALUES (named_struct('a', 1, 'b', 'x', 'c', 2));

INSERT INTO p3b_s SELECT named_struct('a', 1);

INSERT INTO p3b_am VALUES (array(named_struct('a', 1, 'b', 'x')));

INSERT INTO p3b_s VALUES (named_struct('x', 1, 'y', 'z'));

SELECT v FROM p3b_s;

SELECT count(*) FROM p3b_m;

-- @set spark.sql.storeAssignmentPolicy = LEGACY
INSERT INTO p3b_m VALUES (named_struct('a', 1, 'b', 'x'));

-- @set spark.sql.storeAssignmentPolicy = STRICT
INSERT INTO p3b_m SELECT named_struct('a', 1, 'b', 'x');

-- ===== Parquet: dates before 1582-10-15 and timestamps before 1900-01-01T00:00:00Z fail the write =====

-- @setup
CREATE TABLE p3b_pd (d DATE, t TIMESTAMP, n TIMESTAMP_NTZ, a ARRAY<DATE>) USING parquet;

-- @setup
CREATE TABLE p3b_od (d DATE, t TIMESTAMP) USING orc;

INSERT INTO p3b_pd VALUES (DATE'1582-10-15', TIMESTAMP'1900-01-01 00:00:00', TIMESTAMP_NTZ'1000-01-01 00:00:00', array(DATE'2000-01-01'));

INSERT INTO p3b_pd VALUES (DATE'1582-10-14', NULL, NULL, NULL);

INSERT INTO p3b_pd VALUES (NULL, TIMESTAMP'1899-12-31 23:59:59', NULL, NULL);

INSERT INTO p3b_pd VALUES (NULL, NULL, NULL, array(DATE'1000-01-01'));

INSERT INTO p3b_pd VALUES (DATE'2000-01-01', NULL, NULL, NULL), (DATE'1000-01-01', NULL, NULL, NULL);

INSERT INTO p3b_pd SELECT date_add(DATE'1582-10-10', CAST(id AS INT)), NULL, NULL, NULL FROM range(10);

INSERT INTO p3b_pd VALUES (NULL, NULL, NULL, NULL);

SELECT d, t, n, a FROM p3b_pd ORDER BY d NULLS LAST;

-- @set spark.sql.parquet.int96RebaseModeInWrite = CORRECTED
INSERT INTO p3b_pd VALUES (NULL, TIMESTAMP'1000-01-01 00:00:00', NULL, NULL);

-- @set spark.sql.parquet.int96RebaseModeInWrite = CORRECTED
INSERT INTO p3b_pd VALUES (DATE'1000-01-01', NULL, NULL, NULL);

-- @set spark.sql.parquet.datetimeRebaseModeInWrite = CORRECTED
INSERT INTO p3b_pd VALUES (DATE'1000-01-01', NULL, NULL, NULL);

SELECT count(*), min(d), min(t) FROM p3b_pd;

INSERT INTO p3b_od VALUES (DATE'1000-01-01', TIMESTAMP'1000-01-01 00:00:00');

SELECT d, t FROM p3b_od;
