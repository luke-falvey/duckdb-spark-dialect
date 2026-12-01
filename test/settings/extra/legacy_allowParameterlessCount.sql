-- count() without arguments: an analysis error (WRONG_NUM_ARGS) unless the legacy setting is on, then Count(Seq())
-- counts the rows where all of its (no) children are not NULL: 0, as an aggregate, per group, as a window function,
-- nested; count(*) and count(1) are the negative controls

SELECT count() FROM VALUES (1), (2), (NULL) t(x);

SELECT x, count(), count(x), count(*) FROM VALUES (1), (2), (NULL), (2) t(x) GROUP BY x ORDER BY x;

SELECT x, count() OVER () FROM VALUES (1), (2) t(x) ORDER BY x;

SELECT count() FROM VALUES (1) t(x) WHERE false;

SELECT count() + 1, typeof(count()) FROM VALUES (1) t(x);

SELECT x FROM VALUES (1), (2) t(x) GROUP BY x HAVING count() = 0 ORDER BY x;

SELECT count(*), count(1), count(x) FROM VALUES (1), (NULL) t(x);
