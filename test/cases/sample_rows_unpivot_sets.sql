-- TABLESAMPLE (n ROWS) is a limit; UNPIVOT's column sets are parenthesised exactly when its values are.

-- @setup
CREATE TABLE sru_t(id INT, g INT) USING parquet;

-- @setup
INSERT INTO sru_t SELECT id, id % 3 FROM range(0, 10, 1, 1);

SELECT id FROM sru_t TABLESAMPLE (3 ROWS) ORDER BY id;

SELECT count(*) FROM sru_t TABLESAMPLE (0 ROWS);

SELECT count(*) FROM sru_t TABLESAMPLE (100 ROWS);

SELECT s.id, r.g FROM sru_t TABLESAMPLE (2 ROWS) s JOIN sru_t r ON r.id = s.id ORDER BY 1;

SELECT (SELECT sum(id) FROM sru_t TABLESAMPLE (3 ROWS));

SELECT sum(id) FROM (SELECT * FROM sru_t WHERE g = 1) TABLESAMPLE (2 ROWS);

-- @setup
CREATE TEMP VIEW sru_v AS SELECT * FROM sru_t TABLESAMPLE (4 ROWS);

SELECT count(*), sum(id) FROM sru_v;

WITH c AS (SELECT * FROM sru_t TABLESAMPLE (4 ROWS)) SELECT a.id FROM c a JOIN c b ON a.id = b.id ORDER BY 1;

SELECT id FROM sru_t TABLESAMPLE (2 ROWS) REPEATABLE (3) ORDER BY id;

SELECT id FROM sru_t TABLESAMPLE (-1 ROWS);

SELECT id, a, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT ((a) FOR b IN (x, y));

SELECT id, a, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT ((a) FOR b IN ((x), (y))) ORDER BY 1, 3;

SELECT id, a, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT (a FOR b IN ((x), (y)));

SELECT id, a, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT (a FOR b IN (x AS q, y)) ORDER BY 1, 3;

SELECT id, a, c, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT ((a, c) FOR b IN ((x, y) AS p, (y, x))) ORDER BY 1, 4;

SELECT id, a, c, b FROM (SELECT id, id x, g y FROM sru_t WHERE id < 2) UNPIVOT ((a, c) FOR b IN ((x, y) AS p, y));
