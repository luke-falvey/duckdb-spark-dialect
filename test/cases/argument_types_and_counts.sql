-- The checks and coercions of function arguments that a grid of every built-in function over every argument type found
-- to differ (live 3.5.10): argument counts are checked before types; sequence's operands (step included) meet at one
-- common type; an expression in the place of a lambda is a function of no parameter

-- @setup
CREATE TABLE atc(id INT, l BIGINT, dt DATE, ts TIMESTAMP, m MAP<STRING, INT>, a ARRAY<INT>, s STRING) USING parquet;

-- @setup
INSERT INTO atc VALUES (1, 3, DATE'2024-01-15', TIMESTAMP'2024-01-17 10:20:30', map('a', 1), array(3, 1), '5'), (2, NULL, NULL, NULL, NULL, NULL, NULL);

SELECT typeof(sequence(dt, ts)), sequence(dt, ts) FROM atc ORDER BY id;

SELECT typeof(sequence(ts, dt)), sequence(ts, dt) FROM atc ORDER BY id;

SELECT typeof(sequence(id, id + 2, 2L)), sequence(id, id + 2, 2L) FROM atc ORDER BY id;

SELECT typeof(sequence(NULL, NULL, 1)), typeof(sequence(NULL, dt)), typeof(sequence(NULL, ts)), typeof(sequence(id, l)) FROM atc WHERE id = 1;

SELECT sequence(dt, ts, INTERVAL 1 DAY) FROM atc;

SELECT sequence(true, true);

SELECT sequence(NULL, INTERVAL 1 DAY);

SELECT sequence(1, 5, 1.5);

SELECT sequence(1, 5, '2');

SELECT sequence(dt, dt, 1) FROM atc;

SELECT sequence(dt, dt, '1') FROM atc;

-- @set spark.sql.ansi.enabled=true
SELECT typeof(sequence(1, '5', 2)), sequence(1, '5', 2);

-- @set spark.sql.ansi.enabled=true
SELECT sequence(1, 5, s) FROM atc WHERE id = 1;

SELECT greatest(1);

SELECT least('x');

SELECT greatest();

SELECT count_if(id) FROM atc;

SELECT count_if(id) OVER () FROM atc;

SELECT count_if('true');

SELECT count_if(NULL), count_if(id = 1), count_if(CAST(NULL AS BOOLEAN)) FROM atc;

SELECT raise_error(array(1));

SELECT map_concat(m), typeof(map_concat(m)) FROM atc ORDER BY id;

SELECT map_concat(map('a', 1)), map_concat(CAST(NULL AS MAP<INT, INT>)), map_concat();

SELECT map_concat(NULL);

SELECT map_concat(1);

SELECT map(map('a', 1), 1);

SELECT map(array(map('a', 1)), 1);

SELECT map_from_arrays(array(map('a', 1)), array(1));

SELECT array(1) + array('a');

SELECT array(1) - array(1.5);

SELECT to_char('x', 'abc');

SELECT to_char(NULL, 'abc');

SELECT to_char(s, '99'), to_varchar(s, '99') FROM atc ORDER BY id;

SELECT trim(array(1), 'x');

SELECT ltrim(map(1, 1), 'x');

SELECT rtrim(1, 21), ltrim(X'31', '12');

SELECT sentences('Hi there. Bye', 1, 2), sentences('Hi there', true);

SELECT sentences('Hi there', array(1));

SELECT transform(a, 5), filter(a, true), filter(a, id = 2), exists(a, true), forall(a, false) FROM atc ORDER BY id;

SELECT filter(a, 1) FROM atc;

SELECT map_filter(m, id = 1), transform_values(m, id), transform_keys(m, 'k') FROM atc ORDER BY id;

SELECT zip_with(a, a, id) FROM atc ORDER BY id;

SELECT upper();

SELECT upper('a', 'b');

SELECT date_add(dt) FROM atc;

SELECT nope, upper('a', 'b') FROM atc;

SELECT upper('a', 'b') FROM missing_table;

SELECT ifnull(1);

SELECT approx_percentile(1);

SELECT corr(1);

SELECT row_number(1) OVER (ORDER BY id) FROM atc;

SELECT array_union(array(1), 2);

SELECT array_contains(array(3, 1), DATE'2024-01-01');

SELECT array_contains(1, 1);

-- @set spark.sql.ansi.enabled=true
SELECT count_if('true'), count_if('no') FROM atc;

-- @set spark.sql.ansi.enabled=true
SELECT count_if('maybe') FROM atc;

-- @set spark.sql.ansi.enabled=true
SELECT count_if(s) FROM atc;

SELECT any(true, false);

SELECT some(id = 1, 2) FROM atc;

SELECT named_struct('a', 1, 'b');

SELECT from_json('{"a": 1}', 5, 6);

SELECT from_csv('1', 1.5, map('a', 1));
