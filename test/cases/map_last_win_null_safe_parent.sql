-- spark.sql.mapKeyDedupPolicy=LAST_WIN: a map under a null-safe parent is built only where the parent's earlier
-- arguments are not NULL (endswith(ch, CAST(map(hex(vc), si) AS STRING)) builds no map where ch is NULL, and vc is
-- NULL there: seed 9169). The dialect's LAST_WIN map read its keys several times (positions over copies of them),
-- and the Spark CSE emulation evaluated those repeats for every row. Over CHAR / VARCHAR parquet columns; live 3.5.10
-- goldens.
-- @config spark.sql.mapKeyDedupPolicy=LAST_WIN
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE mlwn_t (id INT, ch CHAR(5), vc VARCHAR(5), si SMALLINT, s STRING) USING parquet;

-- @setup
INSERT INTO mlwn_t VALUES (1, 'ab', 'ab', 0, 'x'), (2, 'abcde', 'abcde', 32767, NULL), (3, NULL, NULL, -32768, 'y'), (4, '', '', NULL, 'z'), (5, 'x', 'x', 12, NULL), (6, NULL, NULL, 2, 'w');

SELECT id, endswith(ch, CAST(map(hex(vc), si) AS STRING)) AS c0 FROM mlwn_t ORDER BY id;

SELECT endswith(ch, CAST(map(hex(vc), si) AS STRING)) AS c0 FROM mlwn_t EXCEPT SELECT NULL;

SELECT DISTINCT endswith(ch, CAST(map(hex(vc), si) AS STRING)) AS c0 FROM mlwn_t ORDER BY 1;

SELECT id, startswith(vc, CAST(map(vc, si, 'k', 1) AS STRING)) AS c0 FROM mlwn_t ORDER BY id;

SELECT id, endswith(ch, CAST(map_from_arrays(array(vc), array(si)) AS STRING)) AS c0 FROM mlwn_t ORDER BY id;

SELECT id, endswith(ch, CAST(map_from_entries(array(struct(vc, si))) AS STRING)) AS c0 FROM mlwn_t ORDER BY id;

SELECT id, contains(s, CAST(map(vc, si) AS STRING)) AS c0 FROM mlwn_t WHERE id <> 1 ORDER BY id;

SELECT id, concat(ch, CAST(map(hex(vc), si) AS STRING)) AS c0 FROM mlwn_t ORDER BY id;

SELECT id, map(hex(vc), si, hex(vc), 1) AS c0 FROM mlwn_t WHERE vc IS NOT NULL ORDER BY id;

SELECT id, map(hex(vc), si)[hex(vc)] AS c0 FROM mlwn_t WHERE vc IS NOT NULL ORDER BY id;

SELECT id, endswith(ch, CAST(map(hex(vc), si) AS STRING)) FROM mlwn_t WHERE id > 2 ORDER BY id;
