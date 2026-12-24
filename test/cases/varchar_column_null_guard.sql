-- A CHAR(n) / VARCHAR(n) column read twice is no repeated subexpression (Spark reads it as a string, no Cast): a
-- failing later argument stays unevaluated where an earlier one is NULL. An expression over it that occurs twice is
-- one, evaluated for every row. Live 3.5.10, parquet tables; tables seed 409180.

-- @setup
CREATE TABLE vng (id INT, b BOOLEAN, ti TINYINT, g STRING, ch CHAR(5), vc VARCHAR(5), st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO vng VALUES (1, true, 1, 'x', 'c1', 'ab', named_struct('a', 1, 'b', 'p')), (2, true, 2, 'y', 'c2', 'cd', named_struct('a', 2, 'b', 'q')), (3, false, 3, 'z', 'c3', '12', named_struct('a', 3, 'b', 'r'));

SELECT id, lpad(((st.b || g) || if(b, NULL, ch)) || st.b, 0, regexp_extract(vc || ti, '([a-z]+)', 2)) AS c0, sha1(vc) || 'abc' AS c1 FROM vng WHERE b ORDER BY id;

SELECT id, lpad(st.b || if(b, NULL, ch), 0, regexp_extract(vc || ti, '([a-z]+)', 2)), upper(vc) FROM vng ORDER BY id;

SELECT id, rpad(st.b || if(b, NULL, g), 0, regexp_extract(ch || vc, '([a-z]+)', if(b, 2, 1))), sha1(ch) FROM vng ORDER BY id;

SELECT id, contains(st.b || if(b, NULL, ch), regexp_extract(vc || ti, '([a-z]+)', 2)), vc || ti FROM vng WHERE b ORDER BY id;

SELECT id, lpad(st.b, 0, regexp_extract(vc || ti, '([a-z]+)', 2)), sha1(vc) FROM vng WHERE b ORDER BY id;

-- repeated and hoisted, but vc || ti itself cannot raise
SELECT id, lpad(st.b || if(b, NULL, ch) || st.b, 0, regexp_extract(vc || ti, '([a-z]+)', 2)), vc || ti FROM vng WHERE b ORDER BY id;

-- the failing call itself repeated: evaluated for every row
SELECT id, lpad(st.b || if(b, NULL, ch), 0, regexp_extract(vc || ti, '([a-z]+)', 2)), regexp_extract(vc || ti, '([a-z]+)', 2) FROM vng WHERE b ORDER BY id;
