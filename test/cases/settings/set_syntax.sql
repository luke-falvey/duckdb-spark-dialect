-- The syntax of SET / RESET: which keys Spark accepts, the value as typed, and RESET returning no rows.
-- The cases run in order in one session; Spark's answers are recorded.

SET 'my.k'=v;

SET "my.k"=v;

SET `my`.`k`=1;

SET my.`k`=1;

SET my k.x=1;

SET `my k.x`=1;

SET `my k.x`;

SET my.k=1 -- trailing comment
;

SET my.k;

SET my.k=1 /* inner */   2;

SET my.k;

SET my.k="dq";

SET my.k;

SET my.k = x    y  ;

SET my.k;

SET my.k=`b``q`;

SET my.k;

RESET my.k;

RESET;

PREPARE p AS SET 'my.k'='v';

SET spark.sql.warehouse.dir=/tmp/x;

SET spark.sql.sources.schemaStringLengthThreshold=1;

RESET spark.sql.warehouse.dir;

SET sub.x=1;

SELECT '${sub.x}';

SET sub.y=${sub.x};

SET sub.y;

SET sub.z=${hiveconf:sub.x}-${nonexist}-${sub.unknown}-${env:SPARK_DIALECT_NO_SUCH_VAR};

SET sub.z;

SELECT '${spark:sub.x}', '${}', '${ sub.x }', '$${sub.x}', '${sub.x';

SET sub.c=${sub.c};

SET spark.sql.shuffle.partitions=${sub.x};

SET spark.master=local[2];

SET spark.master;

RESET spark.master;

SET spark.app.name=sn_app;

SET spark.app.name;

RESET spark.app.name;

SET spark.some.thing=1;

SET spark.some.thing;

RESET spark.some.thing;

RESET spark.executor.memory;

RESET spark.task.cpus;

SET spark.executor.memory=2g;

-- @xfail explain-set-setting Spark plans EXPLAIN of a SET / RESET of a setting (Execute SetCommand); the dialect raises a syntax error
EXPLAIN SET a.b=1;

-- @xfail explain-set-setting Spark plans EXPLAIN of a SET / RESET of a setting (Execute SetCommand); the dialect raises a syntax error
EXPLAIN RESET a.b;

-- @xfail explain-set-setting Spark plans EXPLAIN of a SET / RESET of a setting (Execute SetCommand); the dialect raises a syntax error
EXPLAIN EXTENDED SET a.b=1;
