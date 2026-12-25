-- HAVING, ROLLUP, CUBE and GROUPING SETS with window functions, also inside window definitions: where Spark filters

-- @setup
CREATE TABLE d11 (g INT, h STRING, x INT) USING parquet;

-- @setup
INSERT INTO d11 VALUES (1,'a',10),(1,'b',20),(2,'a',5),(3,'b',7),(3,'b',8),(4,NULL,100);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g > 1 AND g < 4;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING sum(x) > 6;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING count(*) > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g + 1 > 2;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING s > 40;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING max(h) = 'b';

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g IN (SELECT 3);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING d11.g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING true;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING t > 6;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING sum(x) > 6;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING t > 6 AND g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING t > 6 AND sum(x) > 6;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING T > 6;

SELECT g AS k, sum(x) AS t, sum(sum(x)) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING k > 1;

SELECT upper(h) AS u, count(*) AS c, sum(1) OVER (ORDER BY rank() OVER (ORDER BY upper(h))) AS s FROM d11 GROUP BY upper(h) HAVING c > 1;

SELECT upper(h) AS u, sum(1) OVER (ORDER BY rank() OVER (ORDER BY upper(h))) AS s FROM d11 GROUP BY upper(h) HAVING upper(h) = 'B';

SELECT sum(x), sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g > 1;

SELECT count(*) AS c, sum(1) OVER (ORDER BY rank() OVER (ORDER BY count(*))) AS s FROM d11 HAVING c > 1;

SELECT count(*) AS c, sum(1) OVER (ORDER BY rank() OVER (ORDER BY count(*))) AS s FROM d11;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 HAVING g > 1;

SELECT g, rank() OVER (ORDER BY sum(x)) AS r FROM d11 GROUP BY g HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY CUBE(g);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY GROUPING SETS ((g), ());

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g WITH ROLLUP;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g GROUPING SETS ((g), ());

SELECT g, h, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY ROLLUP(g, h);

SELECT g, h, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY CUBE(g, h);

SELECT g, h, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY g, h GROUPING SETS ((g, h), (g), (h), ());

SELECT g, h, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY g, ROLLUP(h);

SELECT g, h, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY GROUPING SETS ((g, h), (g), (g));

SELECT g, h, grouping_id() AS i, sum(count(*)) OVER (ORDER BY row_number() OVER (ORDER BY grouping_id(), g, h)) AS s FROM d11 GROUP BY ROLLUP(g, h);

SELECT g, h, grouping(h) AS i, sum(grouping(g)) OVER (ORDER BY row_number() OVER (ORDER BY grouping(g), grouping(h), g, h)) AS s FROM d11 GROUP BY ROLLUP(g, h);

SELECT g, h, grouping_id(g, h), sum(1) OVER (PARTITION BY grouping_id(g, h) ORDER BY rank() OVER (ORDER BY g, h)) FROM d11 GROUP BY CUBE(g, h);

SELECT g + 1, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g + 1)) AS s FROM d11 GROUP BY ROLLUP(g + 1);

SELECT g + 1 AS k, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(1);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) ORDER BY g;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) ORDER BY grouping(g), g;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING grouping(g) = 0;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING sum(x) > 6;

SELECT d11.g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(d11.g);

SELECT g, g AS g2, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g);

SELECT DISTINCT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g);

SELECT a.g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY a.g)) AS s FROM d11 a JOIN d11 b ON a.g = b.g GROUP BY ROLLUP(a.g);

SELECT a.g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY a.g)) AS s FROM d11 a JOIN d11 b ON a.g = b.g GROUP BY a.g HAVING a.g > 1;

SELECT a.g, a.h, b.h, sum(1) OVER (ORDER BY rank() OVER (ORDER BY a.g, a.h, b.h)) AS s FROM d11 a JOIN d11 b ON a.g = b.g GROUP BY a.g, ROLLUP(a.h, b.h);

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6 AND g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY CUBE(g) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING sum(x) > 6;

SELECT g AS k, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING k > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g IS NULL;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g IS NOT NULL;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6 AND g > 1;

SELECT g AS k, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING k > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g IS NULL;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING count(*) > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY CUBE(g) HAVING d11.g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING true;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g IN (SELECT 3);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g + 1 > 2;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g ORDER BY sum(x);

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g ORDER BY max(h) DESC, g;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g ORDER BY d11.g DESC;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) ORDER BY sum(x) DESC;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING g > 1 ORDER BY sum(x) DESC;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g ORDER BY s DESC;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g ORDER BY g + 1 DESC;

SELECT sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g, h HAVING h = 'a';

SELECT 1 AS o, sum(1) OVER (ORDER BY rank() OVER (ORDER BY 1)) AS s FROM d11 GROUP BY g HAVING g > 1;

SELECT sum(1) OVER (ORDER BY g) AS s FROM d11 GROUP BY g, h HAVING h = 'a';

SELECT g, sum(x) AS t, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING d11.t > 1;

SELECT max(x) AS g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY d11.g)) AS s FROM d11 GROUP BY d11.g HAVING g > 6;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING EXISTS (SELECT 1 FROM d11 b WHERE b.x > 50 AND b.g = d11.g);

SELECT g, sum(x) AS t, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING t > (SELECT 10);

SELECT g, sum(x) + 1 AS t, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING t + g > 10;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING nosuch > 1;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING x > 1;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING rank() OVER (ORDER BY g) > 1;

SELECT count(*), sum(1) OVER (ORDER BY rank() OVER (ORDER BY sum(x))) AS s FROM d11;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING sum(g) > 1;

SELECT g, sum(x) AS t, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING max(t) > 1;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING sum(x) > 6 AND count(*) > 1;

SELECT g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY g)) AS s FROM d11 GROUP BY g HAVING count(1) > 1;

SELECT a.g, sum(1) OVER (ORDER BY rank() OVER (ORDER BY a.g)) AS s FROM d11 a JOIN d11 b ON a.g = b.g GROUP BY a.g ORDER BY sum(b.x), a.g;

SELECT sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g + 1 AS u, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING u > 2;

SELECT g + 1 AS u, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT 1 AS c, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING c = 2;

SELECT g AS k, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6 OR g > 1;

SELECT g, h, sum(sum(x)) OVER (ORDER BY g, h, sum(x)) AS s FROM d11 GROUP BY ROLLUP(g, h) HAVING h = 'a';

SELECT g, h, sum(sum(x)) OVER (ORDER BY g, h, sum(x)) AS s FROM d11 GROUP BY ROLLUP(g, h) HAVING h = 'a' AND g > 1;

SELECT g, h, sum(sum(x)) OVER (ORDER BY g, h, sum(x)) AS s FROM d11 GROUP BY g, ROLLUP(h) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY GROUPING SETS ((g)) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1 ORDER BY g DESC;

SELECT upper(h) AS u, sum(sum(x)) OVER (ORDER BY rank() OVER (ORDER BY upper(h))) AS s FROM d11 GROUP BY ROLLUP(upper(h)) HAVING u = 'B';

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1 AND sum(x) > 6;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > (SELECT 2);

SELECT g, grouping(g) AS i, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING i = 0;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING x > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING grouping_id() = 0;

SELECT sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g + 1 AS u, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING u > 2;

SELECT g + 1 AS u, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT 1 AS c, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING c = 2;

SELECT g AS k, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, sum(x) AS t, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING t > 6 OR g > 1;

SELECT g, h, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY ROLLUP(g, h) HAVING h = 'a';

SELECT g, h, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY ROLLUP(g, h) HAVING h = 'a' AND g > 1;

SELECT g, h, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g, h, sum(x))) AS s FROM d11 GROUP BY g, ROLLUP(h) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY GROUPING SETS ((g)) HAVING g > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1 ORDER BY g DESC;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1 AND sum(x) > 6;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > (SELECT 2);

SELECT g, grouping(g) AS i, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING i = 0;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING x > 1;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING s > 100;

SELECT g, sum(sum(x)) OVER (ORDER BY row_number() OVER (ORDER BY g)) AS s FROM d11 GROUP BY ROLLUP(g) HAVING grouping_id() = 0;

SELECT g, sum(x) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, rank() OVER (ORDER BY g) AS s FROM d11 GROUP BY ROLLUP(g) HAVING g > 1;

SELECT g, rank() OVER (ORDER BY g) AS s FROM d11 GROUP BY g WITH CUBE HAVING g > 1;

SELECT g, rank() OVER (ORDER BY g) AS s FROM d11 GROUP BY g, x GROUPING SETS ((g), (g, x), ()) HAVING g > 1;

SELECT a.g, rank() OVER (ORDER BY a.g) AS s FROM d11 a JOIN d11 b ON a.g = b.g GROUP BY ROLLUP(a.g) HAVING a.g > 1;
