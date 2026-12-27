-- count of several arguments: DISTINCT, OVER, and arguments that raise.

-- @setup
CREATE TABLE lz_cd(a INT, b STRING, c ARRAY<INT>, s STRUCT<x:INT>, m MAP<INT,INT>) USING parquet;

-- @setup
INSERT INTO lz_cd VALUES (1, 'x', array(1), struct(1), map(1, 1)), (1, 'x', array(1), struct(1), NULL), (NULL, 'y', NULL, NULL, NULL), (2, NULL, array(2), struct(2), map(2, 2));

SELECT count(DISTINCT a, b), count(DISTINCT a, b, c), count(DISTINCT a, s), count(DISTINCT b, 1), count(DISTINCT a, NULL) FROM lz_cd;

SELECT count(DISTINCT a, m) FROM lz_cd;

SELECT a, count(DISTINCT a, b) FROM lz_cd GROUP BY a ORDER BY a;

SELECT a, count(DISTINCT a, b), count(DISTINCT b), sum(DISTINCT a) FROM lz_cd GROUP BY a ORDER BY a;

SELECT count(a, b) OVER (), count(a, c, s) OVER (PARTITION BY a), count(m, 1) OVER (ORDER BY a) FROM lz_cd ORDER BY 1, 2, 3;

SELECT count(DISTINCT a, b) FILTER (WHERE a = 1) FROM lz_cd;

SELECT count(DISTINCT a, a), count(DISTINCT 1, 2), count(DISTINCT lz_cd.*) FROM (SELECT a, b FROM lz_cd) lz_cd;

SELECT count(DISTINCT a, b) + 1 FROM lz_cd HAVING count(DISTINCT a, b) > 0;

SELECT count(DISTINCT a, raise_error('x')) FROM lz_cd WHERE a IS NULL;

SELECT count(a, raise_error('x')) OVER () FROM lz_cd WHERE a IS NULL;
