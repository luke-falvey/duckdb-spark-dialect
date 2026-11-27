-- ${var} in string literals where a constant is required (PIVOT values, from_json schema, named_struct names), the
-- column name of a substituted literal and a view that keeps the text of its creation (Spark substitutes at parse time).

SET x.a=5;

SELECT '${x.a}';

SELECT '${x.a}' AS c;

SELECT * FROM (SELECT '5' k, 1 v) PIVOT (sum(v) FOR k IN ('${x.a}'));

SELECT from_json('{"5":1}', 'a INT, `${x.a}` INT');

SELECT named_struct('${x.a}', 1);

SELECT named_struct('${x.a}', 1).`5`;

CREATE TEMPORARY VIEW v AS SELECT '${x.a}' c;

SET x.a=7;

SELECT * FROM v;

SELECT '${x.a}' FROM v;

SET x.tz=UTC;

SET spark.sql.session.timeZone=${x.tz};

SELECT current_timezone();

SET x.on=true;

SET spark.sql.ansi.enabled=${x.on};

SELECT 1;

SET spark.sql.ansi.enabled=false;

SET sn.x=a;

SELECT concat('${sn.x}', 'b');

SELECT '${sn.x}' || 'b';

SELECT upper('${sn.x}'), length('${sn.x}') + 1;

SELECT concat('${sn.x}', 'b') AS c;

SELECT '$\{sn.x}';

SELECT '${sn.x} $\{sn.x}', length('$\{sn.x}');

SELECT '${spark.sql.shuffle.partitions}';

SELECT '${spark.sql.ansi.enabled}';

SELECT '${hivevar:spark.sql.autoBroadcastJoinThreshold}';

SELECT '${spark.sql.session.timeZone}';

SELECT '${spark.sql.legacy.timeParserPolicy}';

SELECT '${spark.master}-${spark.sql.catalogImplementation}';

SET spark.sql.shuffle.partitions=7;

SELECT '${spark.sql.shuffle.partitions}';

RESET spark.sql.shuffle.partitions;

SELECT '${spark.sql.shuffle.partitions}';

SET sn.v=${spark.sql.ansi.enabled};

SET spark.sql.session.timeZone=${sn.unset};

SET spark.sql.session.timeZone=;

SET spark.sql.session.timeZone=Foo/Bar;

SET spark.sql.session.timeZone=${sn.x};
