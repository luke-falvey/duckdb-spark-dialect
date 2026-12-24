-- reserved table properties (provider, location, owner, external) in TBLPROPERTIES of CREATE TABLE and ALTER TABLE
-- SET TBLPROPERTIES, reserved namespace properties (location, owner) in DBPROPERTIES: UNSUPPORTED_FEATURE (false) or
-- dropped (true); a 'comment' table property is dropped in both modes, other keys are kept
CREATE TABLE nrp_a (a INT) USING parquet TBLPROPERTIES ('provider' = 'x', 'k' = 'v');

CREATE TABLE nrp_b (a INT) USING parquet TBLPROPERTIES ('owner' = 'x');

CREATE TABLE nrp_c (a INT) USING parquet TBLPROPERTIES ('external' = 'true');

-- @setup
CREATE TABLE nrp_t (a INT) USING parquet TBLPROPERTIES ('comment' = 'c', 'k' = 'v');

SHOW TBLPROPERTIES nrp_t;

ALTER TABLE nrp_t SET TBLPROPERTIES ('owner' = 'me', 'j' = 'w');

SHOW TBLPROPERTIES nrp_t;

CREATE DATABASE nrp_db WITH DBPROPERTIES ('owner' = 'x', 'a' = 'b');

SHOW TABLES IN nrp_db;

CREATE TABLE nrp_o (a INT) USING parquet OPTIONS ('provider' = 'x');

CREATE TABLE nrp_m (a INT) USING parquet TBLPROPERTIES ('is_managed_location' = 'x');

ALTER TABLE nrp_t UNSET TBLPROPERTIES ('provider');

SHOW TBLPROPERTIES nrp_t;
