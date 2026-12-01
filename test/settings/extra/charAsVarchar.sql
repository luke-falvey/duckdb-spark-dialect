-- CHAR(n) columns: padded to n characters (false) or kept as VARCHAR(n) (true); comparisons, concatenation,
-- a VARCHAR(n) column as the negative control

-- @setup
CREATE TABLE w_c2 (c CHAR(5), v VARCHAR(5)) USING parquet;

-- @setup
INSERT INTO w_c2 VALUES ('ab', 'ab'), ('abc  ', 'abc  ');

SELECT c, length(c), concat(c, '|'), v, length(v) FROM w_c2 ORDER BY v;

SELECT count(*) FROM w_c2 WHERE c = 'ab';

SELECT octet_length(c), c || v FROM w_c2 ORDER BY v;

-- @setup
CREATE TABLE w_c3 USING parquet AS SELECT c FROM w_c2;

SELECT length(c) FROM w_c3 ORDER BY 1;
