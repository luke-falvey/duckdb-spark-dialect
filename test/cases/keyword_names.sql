-- Spark reserves no word (without spark.sql.ansi.enforceReservedKeywords): a keyword is a table, column or alias name
-- wherever the statement reads no other way.

-- @setup
CREATE TABLE kw_t USING parquet AS SELECT * FROM VALUES (1, 'a'), (2, 'b'), (2, NULL) AS v(id, s);

-- @setup
CREATE TABLE table (row INT, like STRING, using INT, as INT) USING parquet;

-- @setup
INSERT INTO `table` VALUES (1, 'x', 10, 5), (2, 'y', 20, NULL);

-- @setup
CREATE TABLE order (from INT, to INT, group STRING, check BOOLEAN) USING parquet;

-- @setup
INSERT INTO order VALUES (1, 3, 'g', true), (2, 4, 'h', false);

SELECT row, like, using, as FROM table ORDER BY row;

SELECT table.row, table.like FROM table WHERE like = 'x';

SELECT * FROM table ORDER BY row;

SELECT as + 1, using * row FROM table ORDER BY using;

SELECT row AS as, as AS row FROM table ORDER BY 1;

SELECT from, to FROM order ORDER BY from;

SELECT to - from AS select FROM order ORDER BY to;

SELECT group, count(1) FROM order GROUP BY group ORDER BY group;

SELECT check FROM order WHERE check;

SELECT max(to) limit FROM order;

SELECT from FROM order ORDER BY to DESC;

SELECT DISTINCT from FROM order ORDER BY from;

SELECT order.* FROM order ORDER BY order.from;

SELECT * FROM table JOIN order ON row = from ORDER BY row;

SELECT * FROM table t JOIN order u ON t.row = u.from WHERE u.to > 3;

SELECT a.like FROM table a LEFT JOIN order b ON a.row = b.to ORDER BY 1;

SELECT CASE WHEN from = 1 THEN to ELSE from END AS case FROM order ORDER BY 1;

SELECT like LIKE 'x', like IS NULL, row IN (1, 3) FROM table ORDER BY row;

SELECT row BETWEEN as AND using FROM table ORDER BY row;

WITH select AS (SELECT 1 AS where, 2 AS having) SELECT where, having FROM select;

WITH with(on) AS (SELECT 5) SELECT on FROM with;

SELECT to FROM (SELECT id AS to FROM kw_t) WHERE to > 1;

SELECT id to FROM kw_t ORDER BY to;

SELECT id FROM kw_t to WHERE to.id = 1;

SELECT * FROM kw_t limit ORDER BY id, s;

SELECT id and FROM kw_t ORDER BY and;

SELECT transform(array(1, 2), to -> to + 1);

SELECT transform(array(1, 2), (from, to) -> from * to);

SELECT named_struct('from', 1).from;

SELECT x.from.to FROM (SELECT named_struct('from', named_struct('to', 7)).from AS from) AS x;

SELECT sum(id) OVER order FROM kw_t WINDOW order AS (ORDER BY id) ORDER BY 1;

SELECT upper(like), length(like) FROM table ORDER BY row;

SELECT CAST(from AS STRING), CAST(to AS DOUBLE) FROM order ORDER BY from;

SELECT -to, NOT check FROM order ORDER BY to;

SELECT * FROM kw_t LATERAL VIEW explode(array(1, 2)) order AS by ORDER BY id, s, by;

SELECT s, to FROM kw_t LATERAL VIEW explode(array(3)) AS to ORDER BY s;

SELECT count(*) from, 1 to FROM kw_t;

SELECT id, FROM kw_t;

SELECT FROM kw_t;

SELECT id FROM kw_t WHERE;

SELECT id FROM kw_t WHERE ORDER BY id;

SELECT id FROM kw_t GROUP BY;

SELECT ALL FROM kw_t;

SELECT id, id FROM kw_t left;

SELECT id FROM kw_t union;

SELECT id left FROM kw_t ORDER BY 1;

SELECT id FROM kw_t JOIN;

SELECT id FROM kw_t ORDER BY id LIMIT;

SELECT 1 AS;

SELECT 1 +;

SELECT (1;

SELECT * FROM kw_t WHERE id = 1 AND;

INSERT INTO kw_t VALUES;

SELECT id s FROM kw_t s x;

SELECT id FROM VALUES (1) AS union(id);

SELECT id FROM kw_t, lateral;

SELECT table();

SELECT order(1);

SELECT from.id FROM kw_t;

SELECT id AS table FROM kw_t ORDER BY 1;

SELECT table, table + 1, t.table FROM (SELECT id AS table FROM kw_t) t ORDER BY table;

WITH table AS (SELECT 1 AS table) SELECT table.table, table table FROM table;

SELECT id AS row FROM kw_t ORDER BY 1;

SELECT row, row + 1, t.row FROM (SELECT id AS row FROM kw_t) t ORDER BY row;

WITH row AS (SELECT 1 AS row) SELECT row.row, row row FROM row;

SELECT id AS like FROM kw_t ORDER BY 1;

SELECT like, like + 1, t.like FROM (SELECT id AS like FROM kw_t) t ORDER BY like;

WITH like AS (SELECT 1 AS like) SELECT like.like, like like FROM like;

SELECT id AS using FROM kw_t ORDER BY 1;

SELECT using, using + 1, t.using FROM (SELECT id AS using FROM kw_t) t ORDER BY using;

WITH using AS (SELECT 1 AS using) SELECT using.using, using using FROM using;

SELECT id AS as FROM kw_t ORDER BY 1;

SELECT as, as + 1, t.as FROM (SELECT id AS as FROM kw_t) t ORDER BY as;

WITH as AS (SELECT 1 AS as) SELECT as.as, as as FROM as;

SELECT id AS order FROM kw_t ORDER BY 1;

SELECT order, order + 1, t.order FROM (SELECT id AS order FROM kw_t) t ORDER BY order;

WITH order AS (SELECT 1 AS order) SELECT order.order, order order FROM order;

SELECT id AS group FROM kw_t ORDER BY 1;

SELECT group, group + 1, t.group FROM (SELECT id AS group FROM kw_t) t ORDER BY group;

WITH group AS (SELECT 1 AS group) SELECT group.group, group group FROM group;

SELECT id AS from FROM kw_t ORDER BY 1;

SELECT from, from + 1, t.from FROM (SELECT id AS from FROM kw_t) t ORDER BY from;

WITH from AS (SELECT 1 AS from) SELECT from.from, from from FROM from;

SELECT id AS to FROM kw_t ORDER BY 1;

SELECT to, to + 1, t.to FROM (SELECT id AS to FROM kw_t) t ORDER BY to;

WITH to AS (SELECT 1 AS to) SELECT to.to, to to FROM to;

SELECT id AS select FROM kw_t ORDER BY 1;

SELECT select, select + 1, t.select FROM (SELECT id AS select FROM kw_t) t ORDER BY select;

WITH select AS (SELECT 1 AS select) SELECT select.select, select select FROM select;

SELECT id AS where FROM kw_t ORDER BY 1;

SELECT where, where + 1, t.where FROM (SELECT id AS where FROM kw_t) t ORDER BY where;

WITH where AS (SELECT 1 AS where) SELECT where.where, where where FROM where;

SELECT id AS by FROM kw_t ORDER BY 1;

SELECT by, by + 1, t.by FROM (SELECT id AS by FROM kw_t) t ORDER BY by;

WITH by AS (SELECT 1 AS by) SELECT by.by, by by FROM by;

SELECT id AS on FROM kw_t ORDER BY 1;

SELECT on, on + 1, t.on FROM (SELECT id AS on FROM kw_t) t ORDER BY on;

WITH on AS (SELECT 1 AS on) SELECT on.on, on on FROM on;

SELECT id AS and FROM kw_t ORDER BY 1;

SELECT and, and + 1, t.and FROM (SELECT id AS and FROM kw_t) t ORDER BY and;

WITH and AS (SELECT 1 AS and) SELECT and.and, and and FROM and;

SELECT id AS or FROM kw_t ORDER BY 1;

SELECT or, or + 1, t.or FROM (SELECT id AS or FROM kw_t) t ORDER BY or;

WITH or AS (SELECT 1 AS or) SELECT or.or, or or FROM or;

SELECT id AS in FROM kw_t ORDER BY 1;

SELECT in, in + 1, t.in FROM (SELECT id AS in FROM kw_t) t ORDER BY in;

WITH in AS (SELECT 1 AS in) SELECT in.in, in in FROM in;

SELECT id AS is FROM kw_t ORDER BY 1;

SELECT is, is + 1, t.is FROM (SELECT id AS is FROM kw_t) t ORDER BY is;

WITH is AS (SELECT 1 AS is) SELECT is.is, is is FROM is;

SELECT id AS case FROM kw_t ORDER BY 1;

SELECT case, case + 1, t.case FROM (SELECT id AS case FROM kw_t) t ORDER BY case;

WITH case AS (SELECT 1 AS case) SELECT case.case, case b FROM case;

SELECT id AS when FROM kw_t ORDER BY 1;

SELECT when, when + 1, t.when FROM (SELECT id AS when FROM kw_t) t ORDER BY when;

WITH when AS (SELECT 1 AS when) SELECT when.when, when when FROM when;

SELECT id AS then FROM kw_t ORDER BY 1;

SELECT then, then + 1, t.then FROM (SELECT id AS then FROM kw_t) t ORDER BY then;

WITH then AS (SELECT 1 AS then) SELECT then.then, then then FROM then;

SELECT id AS else FROM kw_t ORDER BY 1;

SELECT else, else + 1, t.else FROM (SELECT id AS else FROM kw_t) t ORDER BY else;

WITH else AS (SELECT 1 AS else) SELECT else.else, else else FROM else;

SELECT id AS end FROM kw_t ORDER BY 1;

SELECT end, end + 1, t.end FROM (SELECT id AS end FROM kw_t) t ORDER BY end;

WITH end AS (SELECT 1 AS end) SELECT end.end, end end FROM end;

SELECT id AS check FROM kw_t ORDER BY 1;

SELECT check, check + 1, t.check FROM (SELECT id AS check FROM kw_t) t ORDER BY check;

WITH check AS (SELECT 1 AS check) SELECT check.check, check check FROM check;

SELECT id AS column FROM kw_t ORDER BY 1;

SELECT column, column + 1, t.column FROM (SELECT id AS column FROM kw_t) t ORDER BY column;

WITH column AS (SELECT 1 AS column) SELECT column.column, column column FROM column;

SELECT id AS create FROM kw_t ORDER BY 1;

SELECT create, create + 1, t.create FROM (SELECT id AS create FROM kw_t) t ORDER BY create;

WITH create AS (SELECT 1 AS create) SELECT create.create, create create FROM create;

SELECT id AS desc FROM kw_t ORDER BY 1;

SELECT desc, desc + 1, t.desc FROM (SELECT id AS desc FROM kw_t) t ORDER BY desc;

WITH desc AS (SELECT 1 AS desc) SELECT desc.desc, desc desc FROM desc;

SELECT id AS asc FROM kw_t ORDER BY 1;

SELECT asc, asc + 1, t.asc FROM (SELECT id AS asc FROM kw_t) t ORDER BY asc;

WITH asc AS (SELECT 1 AS asc) SELECT asc.asc, asc asc FROM asc;

SELECT id AS distinct FROM kw_t ORDER BY 1;

SELECT distinct, distinct + 1, t.distinct FROM (SELECT id AS distinct FROM kw_t) t ORDER BY distinct;

WITH distinct AS (SELECT 1 AS distinct) SELECT distinct.distinct, distinct distinct FROM distinct;

SELECT id AS all FROM kw_t ORDER BY 1;

SELECT all, all + 1, t.all FROM (SELECT id AS all FROM kw_t) t ORDER BY all;

WITH all AS (SELECT 1 AS all) SELECT all.all, all all FROM all;

SELECT id AS limit FROM kw_t ORDER BY 1;

SELECT limit, limit + 1, t.limit FROM (SELECT id AS limit FROM kw_t) t ORDER BY limit;

WITH limit AS (SELECT 1 AS limit) SELECT limit.limit, limit limit FROM limit;

SELECT id AS offset FROM kw_t ORDER BY 1;

SELECT offset, offset + 1, t.offset FROM (SELECT id AS offset FROM kw_t) t ORDER BY offset;

WITH offset AS (SELECT 1 AS offset) SELECT offset.offset, offset offset FROM offset;

SELECT id AS having FROM kw_t ORDER BY 1;

SELECT having, having + 1, t.having FROM (SELECT id AS having FROM kw_t) t ORDER BY having;

WITH having AS (SELECT 1 AS having) SELECT having.having, having having FROM having;

SELECT id AS union FROM kw_t ORDER BY 1;

SELECT union, union + 1, t.union FROM (SELECT id AS union FROM kw_t) t ORDER BY union;

WITH union AS (SELECT 1 AS union) SELECT union.union, union union FROM union;

SELECT id AS except FROM kw_t ORDER BY 1;

SELECT except, except + 1, t.except FROM (SELECT id AS except FROM kw_t) t ORDER BY except;

WITH except AS (SELECT 1 AS except) SELECT except.except, except except FROM except;

SELECT id AS join FROM kw_t ORDER BY 1;

SELECT join, join + 1, t.join FROM (SELECT id AS join FROM kw_t) t ORDER BY join;

WITH join AS (SELECT 1 AS join) SELECT join.join, join join FROM join;

SELECT id AS left FROM kw_t ORDER BY 1;

SELECT left, left + 1, t.left FROM (SELECT id AS left FROM kw_t) t ORDER BY left;

WITH left AS (SELECT 1 AS left) SELECT left.left, left left FROM left;

SELECT id AS right FROM kw_t ORDER BY 1;

SELECT right, right + 1, t.right FROM (SELECT id AS right FROM kw_t) t ORDER BY right;

WITH right AS (SELECT 1 AS right) SELECT right.right, right right FROM right;

SELECT id AS full FROM kw_t ORDER BY 1;

SELECT full, full + 1, t.full FROM (SELECT id AS full FROM kw_t) t ORDER BY full;

WITH full AS (SELECT 1 AS full) SELECT full.full, full full FROM full;

SELECT id AS cross FROM kw_t ORDER BY 1;

SELECT cross, cross + 1, t.cross FROM (SELECT id AS cross FROM kw_t) t ORDER BY cross;

WITH cross AS (SELECT 1 AS cross) SELECT cross.cross, cross cross FROM cross;

SELECT id AS natural FROM kw_t ORDER BY 1;

SELECT natural, natural + 1, t.natural FROM (SELECT id AS natural FROM kw_t) t ORDER BY natural;

WITH natural AS (SELECT 1 AS natural) SELECT natural.natural, natural natural FROM natural;

SELECT id AS for FROM kw_t ORDER BY 1;

SELECT for, for + 1, t.for FROM (SELECT id AS for FROM kw_t) t ORDER BY for;

WITH for AS (SELECT 1 AS for) SELECT for.for, for for FROM for;

SELECT id AS foreign FROM kw_t ORDER BY 1;

SELECT foreign, foreign + 1, t.foreign FROM (SELECT id AS foreign FROM kw_t) t ORDER BY foreign;

WITH foreign AS (SELECT 1 AS foreign) SELECT foreign.foreign, foreign foreign FROM foreign;

SELECT id AS primary FROM kw_t ORDER BY 1;

SELECT primary, primary + 1, t.primary FROM (SELECT id AS primary FROM kw_t) t ORDER BY primary;

WITH primary AS (SELECT 1 AS primary) SELECT primary.primary, primary primary FROM primary;

SELECT id AS references FROM kw_t ORDER BY 1;

SELECT references, references + 1, t.references FROM (SELECT id AS references FROM kw_t) t ORDER BY references;

WITH references AS (SELECT 1 AS references) SELECT references.references, references references FROM references;

SELECT id AS unique FROM kw_t ORDER BY 1;

SELECT unique, unique + 1, t.unique FROM (SELECT id AS unique FROM kw_t) t ORDER BY unique;

WITH unique AS (SELECT 1 AS unique) SELECT unique.unique, unique unique FROM unique;

SELECT id AS constraint FROM kw_t ORDER BY 1;

SELECT constraint, constraint + 1, t.constraint FROM (SELECT id AS constraint FROM kw_t) t ORDER BY constraint;

WITH constraint AS (SELECT 1 AS constraint) SELECT constraint.constraint, constraint constraint FROM constraint;

SELECT id AS collate FROM kw_t ORDER BY 1;

SELECT collate, collate + 1, t.collate FROM (SELECT id AS collate FROM kw_t) t ORDER BY collate;

WITH collate AS (SELECT 1 AS collate) SELECT collate.collate, collate collate FROM collate;

SELECT id AS cast FROM kw_t ORDER BY 1;

SELECT cast, cast + 1, t.cast FROM (SELECT id AS cast FROM kw_t) t ORDER BY cast;

WITH cast AS (SELECT 1 AS cast) SELECT cast.cast, cast cast FROM cast;

SELECT id AS array FROM kw_t ORDER BY 1;

SELECT array, array + 1, t.array FROM (SELECT id AS array FROM kw_t) t ORDER BY array;

WITH array AS (SELECT 1 AS array) SELECT array.array, array array FROM array;

SELECT id AS binary FROM kw_t ORDER BY 1;

SELECT binary, binary + 1, t.binary FROM (SELECT id AS binary FROM kw_t) t ORDER BY binary;

WITH binary AS (SELECT 1 AS binary) SELECT binary.binary, binary binary FROM binary;

SELECT id AS both FROM kw_t ORDER BY 1;

SELECT both, both + 1, t.both FROM (SELECT id AS both FROM kw_t) t ORDER BY both;

WITH both AS (SELECT 1 AS both) SELECT both.both, both both FROM both;

SELECT id AS leading FROM kw_t ORDER BY 1;

SELECT leading, leading + 1, t.leading FROM (SELECT id AS leading FROM kw_t) t ORDER BY leading;

WITH leading AS (SELECT 1 AS leading) SELECT leading.leading, leading leading FROM leading;

SELECT id AS trailing FROM kw_t ORDER BY 1;

SELECT trailing, trailing + 1, t.trailing FROM (SELECT id AS trailing FROM kw_t) t ORDER BY trailing;

WITH trailing AS (SELECT 1 AS trailing) SELECT trailing.trailing, trailing trailing FROM trailing;

SELECT id AS fetch FROM kw_t ORDER BY 1;

SELECT fetch, fetch + 1, t.fetch FROM (SELECT id AS fetch FROM kw_t) t ORDER BY fetch;

WITH fetch AS (SELECT 1 AS fetch) SELECT fetch.fetch, fetch fetch FROM fetch;

SELECT id AS into FROM kw_t ORDER BY 1;

SELECT into, into + 1, t.into FROM (SELECT id AS into FROM kw_t) t ORDER BY into;

WITH into AS (SELECT 1 AS into) SELECT into.into, into into FROM into;

SELECT id AS only FROM kw_t ORDER BY 1;

SELECT only, only + 1, t.only FROM (SELECT id AS only FROM kw_t) t ORDER BY only;

WITH only AS (SELECT 1 AS only) SELECT only.only, only only FROM only;

SELECT id AS pivot FROM kw_t ORDER BY 1;

SELECT pivot, pivot + 1, t.pivot FROM (SELECT id AS pivot FROM kw_t) t ORDER BY pivot;

WITH pivot AS (SELECT 1 AS pivot) SELECT pivot.pivot, pivot pivot FROM pivot;

SELECT id AS unpivot FROM kw_t ORDER BY 1;

SELECT unpivot, unpivot + 1, t.unpivot FROM (SELECT id AS unpivot FROM kw_t) t ORDER BY unpivot;

WITH unpivot AS (SELECT 1 AS unpivot) SELECT unpivot.unpivot, unpivot unpivot FROM unpivot;

SELECT id AS lateral FROM kw_t ORDER BY 1;

SELECT lateral, lateral + 1, t.lateral FROM (SELECT id AS lateral FROM kw_t) t ORDER BY lateral;

WITH lateral AS (SELECT 1 AS lateral) SELECT lateral.lateral, lateral lateral FROM lateral;

SELECT id AS outer FROM kw_t ORDER BY 1;

SELECT outer, outer + 1, t.outer FROM (SELECT id AS outer FROM kw_t) t ORDER BY outer;

WITH outer AS (SELECT 1 AS outer) SELECT outer.outer, outer outer FROM outer;

SELECT id AS with FROM kw_t ORDER BY 1;

SELECT with, with + 1, t.with FROM (SELECT id AS with FROM kw_t) t ORDER BY with;

WITH with AS (SELECT 1 AS with) SELECT with.with, with with FROM with;

SELECT id AS analyze FROM kw_t ORDER BY 1;

SELECT analyze, analyze + 1, t.analyze FROM (SELECT id AS analyze FROM kw_t) t ORDER BY analyze;

WITH analyze AS (SELECT 1 AS analyze) SELECT analyze.analyze, analyze analyze FROM analyze;

SELECT id AS describe FROM kw_t ORDER BY 1;

SELECT describe, describe + 1, t.describe FROM (SELECT id AS describe FROM kw_t) t ORDER BY describe;

WITH describe AS (SELECT 1 AS describe) SELECT describe.describe, describe describe FROM describe;

SELECT id AS show FROM kw_t ORDER BY 1;

SELECT show, show + 1, t.show FROM (SELECT id AS show FROM kw_t) t ORDER BY show;

WITH show AS (SELECT 1 AS show) SELECT show.show, show show FROM show;

SELECT id AS default FROM kw_t ORDER BY 1;

SELECT id AS placing FROM kw_t ORDER BY 1;

SELECT placing, placing + 1, t.placing FROM (SELECT id AS placing FROM kw_t) t ORDER BY placing;

WITH placing AS (SELECT 1 AS placing) SELECT placing.placing, placing placing FROM placing;

SELECT id AS qualify FROM kw_t ORDER BY 1;

SELECT qualify, qualify + 1, t.qualify FROM (SELECT id AS qualify FROM kw_t) t ORDER BY qualify;

WITH qualify AS (SELECT 1 AS qualify) SELECT qualify.qualify, qualify qualify FROM qualify;

SELECT id AS returning FROM kw_t ORDER BY 1;

SELECT returning, returning + 1, t.returning FROM (SELECT id AS returning FROM kw_t) t ORDER BY returning;

WITH returning AS (SELECT 1 AS returning) SELECT returning.returning, returning returning FROM returning;

SELECT id AS lambda FROM kw_t ORDER BY 1;

SELECT lambda, lambda + 1, t.lambda FROM (SELECT id AS lambda FROM kw_t) t ORDER BY lambda;

WITH lambda AS (SELECT 1 AS lambda) SELECT lambda.lambda, lambda lambda FROM lambda;

SELECT id AS window FROM kw_t ORDER BY 1;

SELECT window, window + 1, t.window FROM (SELECT id AS window FROM kw_t) t ORDER BY window;

WITH window AS (SELECT 1 AS window) SELECT window.window, window window FROM window;

SELECT id AS grant FROM kw_t ORDER BY 1;

SELECT grant, grant + 1, t.grant FROM (SELECT id AS grant FROM kw_t) t ORDER BY grant;

WITH grant AS (SELECT 1 AS grant) SELECT grant.grant, grant grant FROM grant;

SELECT id AS initially FROM kw_t ORDER BY 1;

SELECT initially, initially + 1, t.initially FROM (SELECT id AS initially FROM kw_t) t ORDER BY initially;

WITH initially AS (SELECT 1 AS initially) SELECT initially.initially, initially initially FROM initially;

SELECT id AS deferrable FROM kw_t ORDER BY 1;

SELECT deferrable, deferrable + 1, t.deferrable FROM (SELECT id AS deferrable FROM kw_t) t ORDER BY deferrable;

WITH deferrable AS (SELECT 1 AS deferrable) SELECT deferrable.deferrable, deferrable deferrable FROM deferrable;

SELECT id AS symmetric FROM kw_t ORDER BY 1;

SELECT symmetric, symmetric + 1, t.symmetric FROM (SELECT id AS symmetric FROM kw_t) t ORDER BY symmetric;

WITH symmetric AS (SELECT 1 AS symmetric) SELECT symmetric.symmetric, symmetric symmetric FROM symmetric;

SELECT id AS do FROM kw_t ORDER BY 1;

SELECT do, do + 1, t.do FROM (SELECT id AS do FROM kw_t) t ORDER BY do;

WITH do AS (SELECT 1 AS do) SELECT do.do, do do FROM do;

SELECT DISTINCT from FROM order;

SELECT id AS from FROM kw_t AS from ORDER BY from.id;

SELECT id FROM kw_t UNION ALL FROM kw_t SELECT id + 1;

WITH from AS (SELECT 1 AS a, 2 AS from) SELECT a FROM from;

WITH from AS (SELECT 1 AS a, 2 AS from) SELECT from.a FROM from;

WITH from AS (SELECT 1 AS a, 2 AS from) SELECT x.from FROM from x;

SELECT 1 union, 2 except;

SELECT (1 foo, 2) AS r, typeof((1 foo, 2));

SELECT (1 else, id limit, 'x') AS r FROM kw_t ORDER BY id, s;

SELECT * FROM VALUES (1 foo, 2), (NULL else, 4) AS t(a, b);

SELECT * FROM VALUES (array(1) minute, 2) AS t(a, b);

SELECT (id, CASE WHEN id = 1 THEN 2 END, INTERVAL 1 DAY, DATE '2024-01-01') AS r FROM kw_t WHERE id = 1;

SELECT (id b, CASE WHEN id = 1 THEN 2 END, INTERVAL 1 DAY, id IS NULL, id IS NOT NULL) AS r FROM kw_t WHERE id = 1;

SELECT (INTERVAL '1' DAY a, INTERVAL '1-2' YEAR TO MONTH, CASE WHEN id = 1 THEN 2 END c) AS r FROM kw_t WHERE id = 1;

SELECT (1 a, 2) IN ((1 b, 2), (3, 4)) AS r, (1 a, 2) NOT IN ((1, 2)) AS n;

SELECT r IN ((1 AS a, 2 AS b)) AS x, (1 a, 2 b) IN (r) AS y, r NOT IN ((1 a, 3 b), (2 a, 2 b)) AS z FROM (SELECT struct(1 AS a, 2 AS b) AS r);

SELECT r IN (SELECT (1 a, 2 b)) AS x, (1 a, 2 b) IN (SELECT r) AS y FROM (SELECT struct(1 AS a, 2 AS b) AS r);

SELECT (1 a, 2) IN (SELECT 1, 2) AS w, (1, (1 a, 2 b)) IN (SELECT 1, (1 a, 2 b)) AS x, ((1 a, 2), 3) IN (((1 b, 2), 3)) AS y;

SELECT default, default + 1, upper(default), t.default FROM (SELECT id AS default FROM kw_t) t ORDER BY default;

SELECT id FROM (SELECT id, id AS default FROM kw_t) WHERE default = 1 GROUP BY id, default HAVING default > 0;

WITH default AS (SELECT 1 AS default) SELECT default.default, default default FROM default;

SELECT default.b FROM (SELECT named_struct('b', 1) AS default);

SELECT default.kw_d.a FROM default.kw_d ORDER BY 1;

-- @setup
CREATE TABLE kw_d (a INT, default INT DEFAULT 7) USING parquet;

-- @setup
INSERT INTO kw_d VALUES (1, 2), (3, DEFAULT), (DEFAULT, 5);

-- @setup
INSERT INTO kw_d (default, a) VALUES (DEFAULT, 9);

-- @setup
INSERT INTO kw_d SELECT default + 1, a FROM kw_d WHERE a = 1;

SELECT * FROM kw_d ORDER BY a, default;

SELECT array[0], array[1] FROM (SELECT array(5, 6) AS array);

SELECT array[id] FROM (SELECT id, array(5, 6, 7) AS array FROM kw_t) ORDER BY 1;

SELECT array[0];

SELECT upper(distinct), count(distinct distinct), count(distinct) FROM (SELECT 'a' AS distinct) GROUP BY distinct;

SELECT upper(all) FROM (SELECT 'a' AS all);

SELECT CASE case WHEN 1 THEN 'one' ELSE 'other' END FROM (SELECT id AS case FROM kw_t) ORDER BY 1;

SELECT CASE CASE WHEN id = 1 THEN 2 ELSE 3 END WHEN 2 THEN 'a' ELSE 'b' END FROM kw_t ORDER BY 1;

SELECT CASE case WHEN case THEN case ELSE case END case FROM (SELECT id AS case FROM kw_t) ORDER BY 1;

SELECT trim(BOTH from FROM 'xax'), trim(from FROM 'xax') FROM (SELECT 'x' AS from);

SELECT id AND from FROM (SELECT true AS id, false AS from);

SELECT transform(array(1, 2), null -> 5), transform(array(1, 2), true -> true), filter(array(1, 2), false -> false);

SELECT transform(array(1, 2), null -> null);

SELECT transform(array(3, 4), (null, x) -> x);

SELECT id minus FROM kw_t ORDER BY 1;

SELECT id AS minus, id + 1 minus FROM kw_t ORDER BY 1;

SELECT id FROM kw_t MINUS FROM kw_t SELECT 1;

SELECT id FROM kw_t MINUS SELECT 1;

SELECT sum(id) OVER from FROM kw_t WINDOW from AS (ORDER BY id) ORDER BY 1;

SELECT sum(id) OVER join FROM kw_t WINDOW join AS (ORDER BY id) ORDER BY 1;

SELECT sum(id) OVER minus FROM kw_t WINDOW minus AS (ORDER BY id) ORDER BY 1;

WITH by AS (SELECT 1 AS id) SELECT * FROM by JOIN kw_t ON by.id = kw_t.id;

WITH by AS (SELECT 1 AS id) SELECT * FROM by JOIN kw_t ORDER BY 2, 3;

WITH by AS (SELECT 1 AS id) SELECT * FROM kw_t JOIN by JOIN by x ORDER BY 1, 2;

SELECT from, from AS from FROM (SELECT 1 AS from) from;

SELECT id, left.c FROM kw_t LATERAL VIEW explode(array(1, 2)) left AS c ORDER BY 1, 2;

SELECT id, using.col FROM kw_t LATERAL VIEW explode(array(1)) using ORDER BY 1;

SELECT id, b FROM kw_t LATERAL VIEW explode(array(1)) as AS b ORDER BY 1;

SELECT id, join.from FROM kw_t LATERAL VIEW explode(array(1)) join AS from ORDER BY 1;

SELECT a, b FROM (SELECT 1) LATERAL VIEW explode(array(1, 2)) x AS a LATERAL VIEW explode(array(3)) full AS b ORDER BY 1;

-- @setup
CREATE TABLE from (timestamp_ntz STRING, a TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO from VALUES ('x', NULL);

-- @setup
INSERT INTO TABLE from VALUES ('y', TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT timestamp_ntz, a FROM `from` ORDER BY 1;

-- @setup
INSERT INTO table VALUES (7, 'z', 1, 1);

-- @setup
INSERT INTO table SELECT 8, 'w', 1, 1;

-- @setup
INSERT INTO TABLE table SELECT 9, 'v', 1, 1;

SELECT row, like FROM table ORDER BY row;

-- @setup
CREATE TABLE or (i INT, not DATE) USING parquet;

-- @setup
INSERT INTO or (not, i) VALUES (DATE '2024-01-01', 1);

SELECT i, not FROM or;

SELECT zip_with(array(1), array(2), (x for, y) -> x);

SELECT zip_with(array(1), array(2), (for, by) -> for + by);

SELECT sum(id) OVER as FROM kw_t WINDOW as AS (ORDER BY id) ORDER BY 1;

SELECT id, over.b FROM kw_t LATERAL VIEW explode(array(1)) over AS b ORDER BY 1;

-- @setup
CREATE TABLE purge (a INT) USING parquet;

-- @setup
ALTER TABLE purge ADD COLUMN after INT;

-- @setup
ALTER TABLE purge ADD COLUMNS (b INT, first STRING AFTER a);

SELECT * FROM purge;

-- @setup
DROP TABLE purge;

SELECT * FROM purge;

-- @setup
DROP TABLE IF EXISTS purge;

-- @setup
INSERT INTO kw_t SELECT id returning FROM (SELECT 5 AS id);

-- @setup
INSERT INTO kw_t SELECT id returning, 'r' FROM (SELECT 6 AS id);

SELECT * FROM kw_t ORDER BY id, s;

SELECT order + 0 AS c0, order + 1 AS c1, order + 2 AS c2, order + 3 AS c3, order + 4 AS c4, order + 5 AS c5, order + 6 AS c6, order + 7 AS c7, order + 8 AS c8, order + 9 AS c9, order + 10 AS c10, order + 11 AS c11, order + 12 AS c12, order + 13 AS c13, order + 14 AS c14, order + 15 AS c15, order + 16 AS c16, order + 17 AS c17, order + 18 AS c18, order + 19 AS c19, order + 20 AS c20, order + 21 AS c21, order + 22 AS c22, order + 23 AS c23, order + 24 AS c24, order + 25 AS c25, order + 26 AS c26, order + 27 AS c27, order + 28 AS c28, order + 29 AS c29, order + 30 AS c30, order + 31 AS c31, order + 32 AS c32, order + 33 AS c33, order + 34 AS c34, order + 35 AS c35, order + 36 AS c36, order + 37 AS c37, order + 38 AS c38, order + 39 AS c39, order + 40 AS c40, order + 41 AS c41, order + 42 AS c42, order + 43 AS c43, order + 44 AS c44, order + 45 AS c45, order + 46 AS c46, order + 47 AS c47, order + 48 AS c48, order + 49 AS c49, order + 50 AS c50, order + 51 AS c51, order + 52 AS c52, order + 53 AS c53, order + 54 AS c54, order + 55 AS c55, order + 56 AS c56, order + 57 AS c57, order + 58 AS c58, order + 59 AS c59, order + 60 AS c60, order + 61 AS c61, order + 62 AS c62, order + 63 AS c63, order + 64 AS c64, order + 65 AS c65, order + 66 AS c66, order + 67 AS c67, order + 68 AS c68, order + 69 AS c69, order + 70 AS c70, order + 71 AS c71, order + 72 AS c72, order + 73 AS c73, order + 74 AS c74, order + 75 AS c75, order + 76 AS c76, order + 77 AS c77, order + 78 AS c78, order + 79 AS c79, order + 80 AS c80, order + 81 AS c81, order + 82 AS c82, order + 83 AS c83, order + 84 AS c84, order + 85 AS c85, order + 86 AS c86, order + 87 AS c87, order + 88 AS c88, order + 89 AS c89, order + 90 AS c90, order + 91 AS c91, order + 92 AS c92, order + 93 AS c93, order + 94 AS c94, order + 95 AS c95, order + 96 AS c96, order + 97 AS c97, order + 98 AS c98, order + 99 AS c99, order + 100 AS c100, order + 101 AS c101, order + 102 AS c102, order + 103 AS c103, order + 104 AS c104, order + 105 AS c105, order + 106 AS c106, order + 107 AS c107, order + 108 AS c108, order + 109 AS c109, order + 110 AS c110, order + 111 AS c111, order + 112 AS c112, order + 113 AS c113, order + 114 AS c114, order + 115 AS c115, order + 116 AS c116, order + 117 AS c117, order + 118 AS c118, order + 119 AS c119, order + 120 AS c120, order + 121 AS c121, order + 122 AS c122, order + 123 AS c123, order + 124 AS c124, order + 125 AS c125, order + 126 AS c126, order + 127 AS c127, order + 128 AS c128, order + 129 AS c129, order + 130 AS c130, order + 131 AS c131, order + 132 AS c132, order + 133 AS c133, order + 134 AS c134, order + 135 AS c135, order + 136 AS c136, order + 137 AS c137, order + 138 AS c138, order + 139 AS c139, order + 140 AS c140, order + 141 AS c141, order + 142 AS c142, order + 143 AS c143, order + 144 AS c144, order + 145 AS c145, order + 146 AS c146, order + 147 AS c147, order + 148 AS c148, order + 149 AS c149, order + 150 AS c150, order + 151 AS c151, order + 152 AS c152, order + 153 AS c153, order + 154 AS c154, order + 155 AS c155, order + 156 AS c156, order + 157 AS c157, order + 158 AS c158, order + 159 AS c159, order + 160 AS c160, order + 161 AS c161, order + 162 AS c162, order + 163 AS c163, order + 164 AS c164, order + 165 AS c165, order + 166 AS c166, order + 167 AS c167, order + 168 AS c168, order + 169 AS c169, order + 170 AS c170, order + 171 AS c171, order + 172 AS c172, order + 173 AS c173, order + 174 AS c174, order + 175 AS c175, order + 176 AS c176, order + 177 AS c177, order + 178 AS c178, order + 179 AS c179, order + 180 AS c180, order + 181 AS c181, order + 182 AS c182, order + 183 AS c183, order + 184 AS c184, order + 185 AS c185, order + 186 AS c186, order + 187 AS c187, order + 188 AS c188, order + 189 AS c189, order + 190 AS c190, order + 191 AS c191, order + 192 AS c192, order + 193 AS c193, order + 194 AS c194, order + 195 AS c195, order + 196 AS c196, order + 197 AS c197, order + 198 AS c198, order + 199 AS c199, order + 200 AS c200, order + 201 AS c201, order + 202 AS c202, order + 203 AS c203, order + 204 AS c204, order + 205 AS c205, order + 206 AS c206, order + 207 AS c207, order + 208 AS c208, order + 209 AS c209, order + 210 AS c210, order + 211 AS c211, order + 212 AS c212, order + 213 AS c213, order + 214 AS c214, order + 215 AS c215, order + 216 AS c216, order + 217 AS c217, order + 218 AS c218, order + 219 AS c219, order + 220 AS c220, order + 221 AS c221, order + 222 AS c222, order + 223 AS c223, order + 224 AS c224, order + 225 AS c225, order + 226 AS c226, order + 227 AS c227, order + 228 AS c228, order + 229 AS c229, order + 230 AS c230, order + 231 AS c231, order + 232 AS c232, order + 233 AS c233, order + 234 AS c234, order + 235 AS c235, order + 236 AS c236, order + 237 AS c237, order + 238 AS c238, order + 239 AS c239, order + 240 AS c240, order + 241 AS c241, order + 242 AS c242, order + 243 AS c243, order + 244 AS c244, order + 245 AS c245, order + 246 AS c246, order + 247 AS c247, order + 248 AS c248, order + 249 AS c249, order + 250 AS c250, order + 251 AS c251, order + 252 AS c252, order + 253 AS c253, order + 254 AS c254, order + 255 AS c255, order + 256 AS c256, order + 257 AS c257, order + 258 AS c258, order + 259 AS c259, order + 260 AS c260, order + 261 AS c261, order + 262 AS c262, order + 263 AS c263, order + 264 AS c264, order + 265 AS c265, order + 266 AS c266, order + 267 AS c267, order + 268 AS c268, order + 269 AS c269, order + 270 AS c270, order + 271 AS c271, order + 272 AS c272, order + 273 AS c273, order + 274 AS c274, order + 275 AS c275, order + 276 AS c276, order + 277 AS c277, order + 278 AS c278, order + 279 AS c279, order + 280 AS c280, order + 281 AS c281, order + 282 AS c282, order + 283 AS c283, order + 284 AS c284, order + 285 AS c285, order + 286 AS c286, order + 287 AS c287, order + 288 AS c288, order + 289 AS c289, order + 290 AS c290, order + 291 AS c291, order + 292 AS c292, order + 293 AS c293, order + 294 AS c294, order + 295 AS c295, order + 296 AS c296, order + 297 AS c297, order + 298 AS c298, order + 299 AS c299, order + 300 AS c300, order + 301 AS c301, order + 302 AS c302, order + 303 AS c303, order + 304 AS c304, order + 305 AS c305, order + 306 AS c306, order + 307 AS c307, order + 308 AS c308, order + 309 AS c309, order + 310 AS c310, order + 311 AS c311, order + 312 AS c312, order + 313 AS c313, order + 314 AS c314, order + 315 AS c315, order + 316 AS c316, order + 317 AS c317, order + 318 AS c318, order + 319 AS c319, order + 320 AS c320, order + 321 AS c321, order + 322 AS c322, order + 323 AS c323, order + 324 AS c324, order + 325 AS c325, order + 326 AS c326, order + 327 AS c327, order + 328 AS c328, order + 329 AS c329, order + 330 AS c330, order + 331 AS c331, order + 332 AS c332, order + 333 AS c333, order + 334 AS c334, order + 335 AS c335, order + 336 AS c336, order + 337 AS c337, order + 338 AS c338, order + 339 AS c339, order + 340 AS c340, order + 341 AS c341, order + 342 AS c342, order + 343 AS c343, order + 344 AS c344, order + 345 AS c345, order + 346 AS c346, order + 347 AS c347, order + 348 AS c348, order + 349 AS c349, order + 350 AS c350, order + 351 AS c351, order + 352 AS c352, order + 353 AS c353, order + 354 AS c354, order + 355 AS c355, order + 356 AS c356, order + 357 AS c357, order + 358 AS c358, order + 359 AS c359, order + 360 AS c360, order + 361 AS c361, order + 362 AS c362, order + 363 AS c363, order + 364 AS c364, order + 365 AS c365, order + 366 AS c366, order + 367 AS c367, order + 368 AS c368, order + 369 AS c369, order + 370 AS c370, order + 371 AS c371, order + 372 AS c372, order + 373 AS c373, order + 374 AS c374, order + 375 AS c375, order + 376 AS c376, order + 377 AS c377, order + 378 AS c378, order + 379 AS c379, order + 380 AS c380, order + 381 AS c381, order + 382 AS c382, order + 383 AS c383, order + 384 AS c384, order + 385 AS c385, order + 386 AS c386, order + 387 AS c387, order + 388 AS c388, order + 389 AS c389, order + 390 AS c390, order + 391 AS c391, order + 392 AS c392, order + 393 AS c393, order + 394 AS c394, order + 395 AS c395, order + 396 AS c396, order + 397 AS c397, order + 398 AS c398, order + 399 AS c399 FROM (SELECT 1 AS order);

SELECT to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + to + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from + from AS n FROM (SELECT 1 AS to, 2 AS from);

-- @config spark.sql.ansi.enabled=true
-- @config spark.sql.ansi.enforceReservedKeywords=true

SELECT id AS to FROM kw_t;

SELECT order FROM (SELECT 1 AS `order`);

SELECT id FROM kw_t to;

SELECT `to` FROM (SELECT 1 AS `to`);

SELECT (1 foo, 2) AS r;

SELECT distinct FROM (SELECT 1 AS `distinct`);
