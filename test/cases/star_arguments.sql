-- a star among a function's arguments: the columns it stands for

-- @setup
CREATE TABLE c3 (id INT, k INT) USING parquet;

-- @setup
INSERT INTO c3 VALUES (1, 1), (2, NULL), (3, 5);

-- @setup
CREATE TABLE c3s (a STRING, b STRING) USING parquet;

-- @setup
INSERT INTO c3s VALUES ('x', 'y'), ('z', NULL);

SELECT concat(c3s.*) FROM c3s;

SELECT concat(*) FROM c3s;

SELECT concat(*, 'q') FROM c3s;

SELECT concat_ws('-', *) FROM c3s;

SELECT greatest(k, *) FROM c3;

SELECT greatest(c3.*, 0) FROM c3;

SELECT least(*) FROM c3;

SELECT coalesce(*) FROM c3;

SELECT coalesce(k, *) FROM c3;

SELECT array(*) FROM c3;

SELECT array(c3.*, 7) FROM c3;

SELECT map(*) FROM c3;

SELECT hash(*) FROM c3;

SELECT hash(*, 1) FROM c3;

SELECT xxhash64(*) FROM c3;

SELECT struct(*) FROM c3;

SELECT struct(*, 1) FROM c3;

SELECT to_json(struct(*)) FROM c3;

SELECT max(struct(c3.*)) FROM c3;

SELECT max(named_struct('x', id)) FROM c3;

SELECT max(*) FROM (SELECT id FROM c3);

SELECT max_by(*) FROM c3;

SELECT max_by(c3.*) FROM c3;

SELECT sum(DISTINCT *) FROM (SELECT k FROM c3);

SELECT count(DISTINCT *) FROM c3;

SELECT count(DISTINCT c3.*) FROM c3;

SELECT count(DISTINCT c3.*, 1) FROM c3;

SELECT sort_array(collect_list(*)) FROM (SELECT k FROM c3);

SELECT sort_array(collect_list(struct(*))) FROM c3;

SELECT covar_pop(*) FROM c3;

SELECT pmod(*) FROM c3;

SELECT if(id > 1, *) FROM c3;

SELECT nvl(*) FROM c3;

SELECT nvl2(k, *) FROM c3;

SELECT abs(*) FROM (SELECT id FROM c3);

SELECT upper(*) FROM (SELECT a FROM c3s);

SELECT substring(*, 1) FROM (SELECT a FROM c3s);

SELECT format_string('%s-%s', *) FROM c3s;

SELECT row_number() OVER (PARTITION BY *) FROM c3;

SELECT sum(*) OVER (ORDER BY id) FROM (SELECT id FROM c3);

SELECT max_by(*) OVER (ORDER BY id) FROM c3;

SELECT first(*) FROM (SELECT id FROM c3);

SELECT cast(* AS STRING) FROM (SELECT id FROM c3);

SELECT 1 + * FROM (SELECT id FROM c3);

SELECT upper(*) FROM c3s;

SELECT id FROM c3 WHERE coalesce(*) > 1;

SELECT id FROM c3 ORDER BY hash(*);

SELECT concat(*) FROM c3s GROUP BY 1;

SELECT explode(array(*)) FROM c3;

SELECT explode(*) FROM (SELECT array(1, 2) AS a);

SELECT date_add(*) FROM (SELECT DATE'2020-01-01' AS d, 3 AS n);

SELECT nullif(*) FROM c3;

SELECT concat(*) AS x FROM c3s;

SELECT concat(upper(*)) FROM (SELECT a FROM c3s);

-- @setup
CREATE TABLE d5 USING parquet AS SELECT * FROM VALUES (1, 'a', true, array(1)), (2, '2', false, array(2,3)) AS t(id, s, b, arr);

SELECT hash(s, d5.*, 1) FROM d5;

SELECT x.id, concat(x.*) FROM (SELECT id, s FROM d5) x JOIN d5 y ON x.id = y.id;

SELECT concat_ws(',', *) FROM (SELECT id, s FROM d5) x JOIN (SELECT id FROM d5) y ON x.id = y.id;

SELECT concat_ws(',', *) FROM (SELECT id, s FROM d5) x JOIN (SELECT id FROM d5) y USING (id);

SELECT (SELECT concat(d.*) ) FROM (SELECT s FROM d5) d;

WITH c AS (SELECT concat(*) AS q FROM (SELECT id, s FROM d5)) SELECT hash(*), q FROM c;

SELECT greatest(*) FROM (SELECT id, id + 1 AS `a b`, id + 2 AS `c``d` FROM d5);

SELECT array(*)[0], struct(*).id, map(*)[1] FROM (SELECT id, id + 1 AS k FROM d5);

SELECT struct(1, *, 2).col3 FROM (SELECT id FROM d5);

SELECT concat(*), concat(*) FROM (SELECT s FROM d5) UNION ALL SELECT concat(*), 'x' FROM (SELECT s, id FROM d5);

SELECT id, count(*) OVER (), max(struct(*)) OVER (PARTITION BY id) FROM (SELECT id, s FROM d5);

SELECT id FROM d5 GROUP BY id HAVING max(struct(*)) IS NOT NULL;

SELECT concat(*) FROM VALUES ('a', 'b') AS t(x, y);

SELECT hash(*);

SELECT transform(array(1), x -> hash(*)) FROM d5;

SELECT named_struct('a', array(*)) FROM (SELECT id FROM d5);

SELECT DISTINCT hash(*) FROM (SELECT 1 AS z FROM d5);

SELECT hash(*) AS h, count(*) AS c FROM (SELECT id FROM d5) GROUP BY id;
