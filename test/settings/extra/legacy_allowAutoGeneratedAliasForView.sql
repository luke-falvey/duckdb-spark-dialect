-- A permanent view whose select list has an expression without an alias: rejected (false) or named by Spark (true);
-- columns, aliases, star and a temporary view as negative controls

-- @setup
CREATE VIEW w_v2 AS SELECT x, x + 1 AS y FROM VALUES (1) AS t(x);

SELECT * FROM w_v2;

-- @setup
CREATE VIEW w_v3 AS SELECT upper('a');

SELECT * FROM w_v3;

-- @setup
CREATE TEMPORARY VIEW w_v4 AS SELECT 1 + 1;

SELECT * FROM w_v4;

-- @setup
CREATE VIEW w_v5 AS SELECT * FROM VALUES (1, 2) AS t(a, b);

SELECT * FROM w_v5;
