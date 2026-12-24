-- false: DEFAULT in a column definition (CREATE TABLE, ALTER TABLE ADD COLUMN, ALTER COLUMN SET DEFAULT) is
-- UNSUPPORTED_DEFAULT_VALUE and the DEFAULT keyword in INSERT VALUES is unresolved; a table created under true
-- still fills an omitted column from its default
-- @setup
CREATE TABLE dce_t (a INT, b INT) USING parquet;

-- @setup
CREATE TABLE dce_k (a INT, b INT) USING parquet;

INSERT INTO dce_k VALUES (1, DEFAULT);

SELECT * FROM dce_k;

CREATE TABLE dce_u (a INT, b INT DEFAULT 5) USING parquet;

ALTER TABLE dce_t ADD COLUMN c INT DEFAULT 3;

ALTER TABLE dce_t ALTER COLUMN b SET DEFAULT 4;

-- @set spark.sql.defaultColumn.enabled=true
CREATE TABLE dce_w (a INT, b INT DEFAULT 5) USING parquet;

INSERT INTO dce_w (a) VALUES (1);

SELECT * FROM dce_w;
