-- Variable substitution inside words and quoted names

SET x.y=5;

SELECT ${x.y}, '${x.y}', "${x.y}";

SELECT ${spark:x.y};

SELECT ${sparkconf:x.y}, ${hiveconf:x.y};

SELECT '${x.z}';

SELECT ${x.z};

SELECT 1 AS a${x.y};

SELECT `a${x.y}` FROM (SELECT 1 AS a5);

SELECT '$${x.y}';

SELECT '${x.${x.y}}';

SELECT /* ${x.y} */ 2;

SET x.t=svtabv;

CREATE TABLE ${x.t}(id INT) USING parquet;

INSERT INTO ${hiveconf:x.t} VALUES (${x.y});

SELECT * FROM ${x.t};

SET spark.sql.variable.substitute=false;

SELECT '${x.y}';

SELECT ${x.y};

SET spark.sql.variable.substitute=true;

SET x.u='${x.y}';

SET x.u;

SELECT ${x.u};

SET x.v=${x.y}6;

SELECT ${x.v};

SELECT concat('$', '{x.y}');

SELECT '\${x.y}';

SELECT r'${x.y}';

SELECT 1 AS ${x.y}a;

SELECT 1 AS b${x.y}a_${x.y}c, 2 AS `q${x.y}`, `b5a_5c` FROM (SELECT 3 AS b${x.y}a_5c);

SELECT ${x.y}5, ${x.y}.5, 1${x.y};

SELECT a.id${x.y} FROM (SELECT 1 AS id5) a;

CREATE TABLE svtab${x.y}(id${x.y} INT) USING parquet;

INSERT INTO svtab5 VALUES (1);

SELECT id5 FROM svtab${x.y} t${x.y} WHERE t5.id${x.y}=1;

SELECT ${x.y}${x.y};

SELECT a${x.zz} FROM (SELECT 1 AS a);

SELECT `a${x.zz}` FROM (SELECT 1 AS a);

SELECT 1 AS `a${x.zz}`;

SELECT;

SELECT DISTINCT;

SELECT 1 AS b${x.y}a_${x.y}c;

SELECT 1 AS b${x.y}a, 2 AS `q${x.y}`;

SELECT 1 AS b${x.y}a_5c, `b5a_5c` FROM (SELECT 3 AS b${x.y}a_5c);

SELECT ${x.y}5;

SELECT ${x.y}.5;

SELECT 1${x.y};

SELECT 1.${x.y};

SELECT ${x.y}5, 1;

SELECT 2, ${x.y}5;
