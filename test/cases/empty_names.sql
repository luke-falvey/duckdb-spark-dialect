-- Spark's empty name: a column or alias named `` or by an empty string, through DESCRIBE, views, CTAS and types
-- @setup
CREATE OR REPLACE TEMPORARY VIEW en_v AS SELECT 1 AS ``, 2 AS b;

SELECT 1 AS ``, '', typeof('');

SELECT * FROM en_v;

DESCRIBE en_v;

DESCRIBE QUERY SELECT 1 AS ``;

DESCRIBE SELECT '';

SELECT typeof(struct(1 AS ``));

SELECT struct(1 AS ``) AS s;

SELECT * FROM (SELECT '', '');

SELECT `` + 1 FROM en_v;

-- named_struct with an empty field name: a name evaluated at bind time, field access and to_json
SELECT to_json(named_struct(CAST('' AS STRING), 1, 'b', 2));

SELECT named_struct('', 1, 'b', 2).b;

SELECT to_json(array(named_struct('', 1)));
