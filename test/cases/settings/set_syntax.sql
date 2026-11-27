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
