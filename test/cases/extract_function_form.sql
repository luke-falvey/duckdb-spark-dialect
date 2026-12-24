-- extract(field, source), the function form: any foldable field expression, not only a word or a string literal.
-- Spark reads it as date_part(field, source) and names it extract(field FROM source); a NULL field is a NULL DOUBLE,
-- a field that is no foldable string fails analysis. EXTRACT(word FROM source) keeps its own rule. (args_sweep seed
-- 9143: extract(NULL, DATE '2019-08-12') was a parse error)

SELECT extract(NULL, DATE '2019-08-12');

SELECT extract(CAST(NULL AS STRING), DATE '2019-08-12');

SELECT extract(NULL, NULL);

SELECT extract('year', DATE '2019-08-12'), extract(concat('ye', 'ar'), DATE '2019-08-12'),
       extract(lower('MONTH'), TIMESTAMP '2019-08-12 01:02:03');

SELECT extract(year FROM DATE '2019-08-12'), EXTRACT(Hour FROM TIMESTAMP '2019-08-12 01:02:03');

SELECT extract(nullif('day', 'day'), d) FROM VALUES (DATE '2024-02-29'), (NULL) AS t(d);

SELECT extract(1, DATE '2019-08-12');

SELECT extract(s, DATE '2019-08-12') FROM VALUES ('year') AS t(s);

SELECT extract('foo', DATE '2019-08-12');
