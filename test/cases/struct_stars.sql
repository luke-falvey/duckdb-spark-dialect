-- st.* of a struct column next to ORDER BY and lateral aliases, and structs with repeated field names.

-- @setup
CREATE TABLE stard(id INT, nm STRING, st STRUCT<x:INT,y:STRING>) USING parquet;

-- @setup
INSERT INTO stard VALUES (10,'eng',named_struct('x',1,'y','p')),(20,'ops',NULL),(30,'hr',named_struct('x',3,'y','q'));

SELECT st.* FROM stard ORDER BY x;

SELECT st.* FROM stard ORDER BY x + 1 DESC;

SELECT st.*, id FROM stard ORDER BY y;

SELECT stard.st.* FROM stard ORDER BY x;

SELECT st.* FROM stard ORDER BY X;

SELECT st.*, st.* FROM stard ORDER BY x;

SELECT st.*, 1 AS x FROM stard ORDER BY x;

SELECT id, st.* FROM stard ORDER BY nope;

SELECT DISTINCT st.* FROM stard ORDER BY x;

SELECT st.* FROM stard ORDER BY id;

SELECT s.* FROM (SELECT named_struct('id', 40 - id, 'q', id) s, id FROM stard) ORDER BY id;

SELECT s.* FROM (SELECT named_struct('id', 40 - id, 'q', id) s, id FROM stard) ORDER BY q;

SELECT st.* FROM stard WHERE x > 1;

SELECT st.* EXCEPT (y) FROM stard ORDER BY x;

SELECT * FROM (SELECT st.* FROM stard) ORDER BY x;

SELECT st.* FROM stard ORDER BY 1;

SELECT count(*), st.* FROM stard GROUP BY st ORDER BY x;

SELECT st.* FROM stard SORT BY x;

SELECT st.*, x + 1 FROM stard;

SELECT st.*, row_number() OVER (ORDER BY id) r FROM stard ORDER BY r;

SELECT to_json(struct(a, a)) FROM VALUES (array(1)) t(a);

SELECT to_json(arrays_zip(a, a)) FROM VALUES (array(1)) t(a);

SELECT to_json(arrays_zip(a, b, a)) FROM VALUES (array(1), array(2, 3)) t(a, b);

SELECT typeof(arrays_zip(a, a)) FROM VALUES (array(1)) t(a);

SELECT to_json(arrays_zip(a, a)[0]) FROM VALUES (array(1)) t(a);

SELECT arrays_zip(a, a)[0].a FROM VALUES (array(1)) t(a);

SELECT CAST(arrays_zip(a, a) AS STRING) FROM VALUES (array(1)) t(a);

SELECT to_json(z) FROM (SELECT explode(arrays_zip(a, a)) z FROM VALUES (array(1)) t(a));

SELECT inline(arrays_zip(a, a)) FROM VALUES (array(1)) t(a);

SELECT to_json(arrays_zip(a, A)) FROM VALUES (array(1)) t(a);

SELECT to_json(arrays_zip(t.a, u.a)) FROM VALUES (array(1)) t(a), VALUES (array(2)) u(a);

SELECT arrays_zip(s.x, a), arrays_zip(array(1), a), arrays_zip(a) FROM VALUES (array(1), named_struct('x', array(5))) t(a, s);

SELECT id, to_json(named_struct('p', 1, 'p', 2)) FROM range(1);

SELECT st.*, x + 1 FROM (SELECT named_struct('x', 1) st);
