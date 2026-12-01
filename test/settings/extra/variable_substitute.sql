-- an unset setting is substituted by '' (SQLConf.getConfString(key, "")): string settings with or without a default and the hive ones; a set one by its value
SELECT '[${spark.sql.defaultCatalog}]', '[${hive.metastore.version}]', '[${spark.sql.hive.metastore.version}]', '[${spark.sql.optimizer.excludedRules}]', '[${spark.sql.sources.default}]', '[${spark.sql.columnNameOfCorruptRecord}]', '[${spark.sql.globalTempDatabase}]', '[${spark.sql.execution.pandas.udf.buffer.size}]', '[${hiveconf:spark.sql.defaultCatalog}]';

-- @setup
SET spark.sql.optimizer.excludedRules=org.apache.spark.sql.catalyst.optimizer.ConstantFolding;

SELECT '[${spark.sql.optimizer.excludedRules}]', '[${hiveconf:spark.sql.optimizer.excludedRules}]';

-- @setup
RESET spark.sql.optimizer.excludedRules;

SELECT '[${spark.sql.optimizer.excludedRules}]', '[${spark.sql.sources.default}]';
