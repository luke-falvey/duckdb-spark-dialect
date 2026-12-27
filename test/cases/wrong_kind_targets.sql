-- Statements over an object of the wrong kind: a view is no target of INSERT or ALTER TABLE, a table none of ALTER VIEW,
-- and USE needs a database

-- @setup
CREATE TABLE wkt(a INT) USING parquet;

-- @setup
CREATE VIEW wkt_v AS SELECT a FROM wkt;

-- @setup
CREATE VIEW wkt_w AS SELECT a FROM wkt;

INSERT INTO wkt_v VALUES (1);

INSERT OVERWRITE wkt_v SELECT 1;

ALTER TABLE wkt_v ADD COLUMNS (z INT);

ALTER TABLE wkt_v RENAME TO wkt_x;

ALTER VIEW wkt RENAME TO wkt_x;

USE wkt_no_database;

ALTER VIEW wkt_w RENAME TO wkt_y;

SELECT count(*) FROM wkt_y;

DROP VIEW wkt_y;
