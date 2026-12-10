-- right(s, n) as Spark's If(IsNull(str), NULL, If(len <= 0, '', Substring(str, -len))): every n type, a NULL s with an
-- invalid string n under ANSI (len never evaluated), Unicode; s bound once so a nested right stays linear (parse budget).

-- @setup

CREATE TABLE rf_t (id INT, s STRING, n INT, bn BIGINT, dn DOUBLE, sn STRING, i INT, bin BINARY, u STRING) USING parquet;

-- @setup

INSERT INTO rf_t VALUES (1, 'abcdef', 2, 4294967298, 1.5, '2', 12345, X'616263', 'aé😀b'), (2, NULL, -1, -1, -1.5, 'x', NULL, NULL, NULL), (3, 'xyz', NULL, NULL, NULL, NULL, -7, X'', ''), (4, 'q', 0, 0, 0.0, '0', 0, X'00ff', 'e' || char(769) || 'x'), (5, 'hello', 10, 10, 2.7, ' 3 ', 5, X'41', 'aa');

SELECT id, right(s, n), typeof(right(s, n)) FROM rf_t ORDER BY id;

SELECT id, right(s, -1), right(s, 0), right(s, 100) FROM rf_t ORDER BY id;

SELECT id, right(NULL, n), right(s, NULL), right(NULL, NULL) FROM rf_t ORDER BY id;

SELECT id, right(s, bn) FROM rf_t ORDER BY id;

SELECT id, right(s, dn) FROM rf_t ORDER BY id;

SELECT id, right(s, sn) FROM rf_t ORDER BY id;

SELECT id, right(i, 2), typeof(right(i, 2)) FROM rf_t ORDER BY id;

SELECT id, right(bin, 2), typeof(right(bin, 2)) FROM rf_t ORDER BY id;

SELECT id, right(u, 2), right(u, 1) FROM rf_t ORDER BY id;

SELECT id, right(s, n) IS NULL, right(s, -1) IS NULL FROM rf_t ORDER BY id;

SELECT right('abc', -1), right(CAST(NULL AS STRING), -1), right('abc', 2), typeof(right(NULL, 1));

SELECT id, right(s, -1) / regexp_extract((s || 100), '([a-z]+)', 5) FROM rf_t ORDER BY id;

SELECT id, right(s, n + 0) / regexp_extract((s || 100), '([a-z]+)', 5) FROM rf_t ORDER BY id;

SELECT id, right(s, 2L), right(s, 2.0), right(s, '1') FROM rf_t ORDER BY id;

SELECT id, right(array(s), 1) FROM rf_t ORDER BY id;

SELECT id, right(s, 2147483648) FROM rf_t ORDER BY id;

SELECT id, right(i * 1.5, 3), right(TIMESTAMP'2020-01-01 10:00:00', 5), right(true, 2) FROM rf_t ORDER BY id;

