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

-- @config spark.sql.ansi.enabled=true
-- @config spark.sql.ansi.enforceReservedKeywords=true

SELECT id AS to FROM kw_t;

SELECT order FROM (SELECT 1 AS `order`);

SELECT id FROM kw_t to;

SELECT `to` FROM (SELECT 1 AS `to`);
