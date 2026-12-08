-- an unset setting is substituted by '' (SQLConf.getConfString(key, "")): string settings with or without a default and the hive ones; a set one by its value
-- (not ${spark.sql.hive.metastore.version}: its value depends on whether the Spark session loaded the Hive
-- classes, which register the entry with a validator that rejects '', not on SQL)
SELECT '[${spark.sql.defaultCatalog}]', '[${hive.metastore.version}]', '[${spark.sql.optimizer.excludedRules}]', '[${spark.sql.sources.default}]', '[${spark.sql.columnNameOfCorruptRecord}]', '[${spark.sql.globalTempDatabase}]', '[${spark.sql.execution.pandas.udf.buffer.size}]', '[${hiveconf:spark.sql.defaultCatalog}]';

-- @setup
SET spark.sql.optimizer.excludedRules=org.apache.spark.sql.catalyst.optimizer.ConstantFolding;

SELECT '[${spark.sql.optimizer.excludedRules}]', '[${hiveconf:spark.sql.optimizer.excludedRules}]';

-- @setup
RESET spark.sql.optimizer.excludedRules;

SELECT '[${spark.sql.optimizer.excludedRules}]', '[${spark.sql.sources.default}]';

-- ${...} outside a string literal: Spark substitutes the statement's text before parsing it (a name, an expression,
-- a relation); dotted keys, which both dialects keep as Spark settings
SET vs.col = x;

SELECT ${vs.col} FROM VALUES (7) t(x);

SELECT ${spark:vs.col} + 1 AS y FROM VALUES (7) t(x);

SET vs.rel = VALUES (8) AS r(z);

SELECT * FROM ${vs.rel};

SELECT IDENTIFIER(${vs.col}) FROM VALUES (9) t(x);

CREATE TABLE vs_ctas USING parquet AS SELECT * FROM ${vs.rel};

SELECT * FROM vs_ctas;

-- a SET value keeps ${...} as written when substitution is off, the value when it is on
SET vs.copy = ${vs.col};

SET vs.copy;

-- a SET / RESET key written with ${...}: substituted before the statement is parsed (an invalid key when off)
SET vs.keyname = vs.target;

SET ${vs.keyname} = 5;

SET vs.target;

RESET ${vs.keyname};

SET vs.target;

-- a ';' inside a quoted SET value: Spark parses one SET, whose value may hold a ';' only in backquotes
SET vs.semi = 'a;b';

SET `vs.semi` = 'a;b';

SET vs.semi = `a;b`;

SET vs.semi;
