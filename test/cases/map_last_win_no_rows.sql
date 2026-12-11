-- Under spark.sql.mapKeyDedupPolicy=LAST_WIN a map over a column is built per row: map(elt(5, 0, st.b), 0) over no
-- rows (a filter no row passes) raises nothing, its key NULL only once the dialect folds the out-of-range elt (Spark's
-- CreateMap with a column, and Elt, are never folded). A constant map is folded and raises (CI seed 9175).
-- Live 3.5.10 goldens.
-- @config spark.sql.mapKeyDedupPolicy=LAST_WIN
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE mlnr (id INT, vc VARCHAR(5), ch CHAR(5), st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO mlnr SELECT * FROM VALUES (1, 'ab', 'ab', named_struct('a', 1, 'b', 'x')), (2, NULL, NULL, NULL), (3, 'tr', 'ue', named_struct('a', 2, 'b', NULL)) AS v(id, vc, ch, st);

SELECT map(elt(5, 0, st.b), 0) FROM mlnr WHERE false;

SELECT map(elt(5, 0, st.b), 0) FROM mlnr WHERE CAST(vc || ch AS BOOLEAN) AND id < 3;

SELECT map(elt(5, 0, st.b), 0) FROM mlnr WHERE id > 100;

SELECT map(elt(1, 0, st.b), 0) FROM mlnr WHERE id = 1;

SELECT map(CAST(NULL AS STRING), 0) FROM mlnr WHERE false;

SELECT map(st.b, 0, st.b, 1) FROM mlnr WHERE id = 1;

SELECT id, size(map(elt(5, 0, st.b), id)) FROM mlnr WHERE id > 100;
