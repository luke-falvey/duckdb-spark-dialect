-- true: values written into CHAR(n) / VARCHAR(n) columns are neither padded nor checked against the length, a CHAR
-- column compared with a literal is not padded, a CHAR / VARCHAR in a schema string is a STRING; CAST(x AS CHAR(n))
-- is a STRING in both modes; the table keeps its CHAR / VARCHAR types
-- @setup
CREATE TABLE cvs_t (c CHAR(3), v VARCHAR(3)) USING parquet;

INSERT INTO cvs_t VALUES ('abcde', 'x');

INSERT INTO cvs_t VALUES ('y', 'abcdef');

-- @setup
INSERT INTO cvs_t VALUES ('q', 'q');

SELECT c, length(c), v, length(v) FROM cvs_t ORDER BY v;

SELECT c = 'q', c = 'q  ', v = 'q' FROM cvs_t WHERE v = 'q';

SELECT CAST('ab' AS CHAR(5)), length(CAST('ab' AS CHAR(5))), CAST('abcdef' AS VARCHAR(2)), typeof(CAST('ab' AS CHAR(5)));

SELECT from_json('{"a":"b"}', 'a CHAR(3)'), from_csv('b', 'a VARCHAR(3)');

DESCRIBE cvs_t;
