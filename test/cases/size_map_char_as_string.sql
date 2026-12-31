-- size(map(<column>, ...)) of a CHAR(n) column: with charVarcharAsString the scan adds no padding, so the size is
-- folded and no NULL key is seen

-- @setup
CREATE TABLE smc (id INT, ch CHAR(5), v VARCHAR(5), s STRING) USING parquet;

-- @setup
INSERT INTO smc VALUES (1, 'a', 'a', 'a'), (2, NULL, NULL, NULL);

SELECT size(map(ch, id)) FROM smc;

SELECT size(map(v, id)) FROM smc;

SELECT id, 1 + size(map(ch, id)) FROM smc ORDER BY id;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT size(map(ch, id)) FROM smc;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT id, 1 + size(map(ch, id)) FROM smc ORDER BY id;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT id | cardinality(map(ch, id)) FROM smc;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT map(ch, id) FROM smc;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT size(map(v, id)), size(map(s, id)) FROM smc;

-- @set spark.sql.legacy.charVarcharAsString=true
SELECT size(map(concat(ch, 'x'), id)) FROM smc;
