-- Extra seeds for test/fuzz/args_sweep.py: call forms Spark 3.5.10 accepts that the documented examples in
-- test/spark35_function_docs.json never show, so the sweep would not vary them. Found by listing each function
-- class's constructors whose parameters are all expressions (FunctionRegistry builds a call from any of them) and
-- keeping the arities no documented example uses. Internal constructors no user writes (nvl's `replacement`, the
-- eval mode of try_add, ...) are left out, and so are window functions and table functions, which need an OVER or
-- a FROM the sweep does not vary. One block per seed: `-- @function <name>`, then the statement.

-- @function trim
SELECT trim('a', 'abca');

-- @function ltrim
SELECT ltrim('ab', 'abcab');

-- @function rtrim
SELECT rtrim('ab', 'abcab');

-- @function round
SELECT round(2.5);

-- @function bround
SELECT bround(2.5);

-- @function log
SELECT log(10);

-- @function sort_array
SELECT sort_array(array('b', 'd', NULL, 'c', 'a'));

-- @function regexp_extract
SELECT regexp_extract('100-200', '(\\d+)-(\\d+)');

-- @function regexp_extract_all
SELECT regexp_extract_all('100-200, 300-400', '(\\d+)-(\\d+)');

-- @function regexp_instr
SELECT regexp_instr('user@spark.apache.org', '@[^.]*', 0);

-- @function regexp_replace
SELECT regexp_replace('100-200', '(\\d+)', 'num', 2);

-- @function replace
SELECT replace('ABCabc', 'abc');

-- @function str_to_map
SELECT str_to_map('a:1,b:2,c:3', ',');

-- @function sentences
SELECT sentences('Hi there! Good morning.', 'en');

-- @function sentences
SELECT sentences('Hi there! Good morning.', 'en', 'US');

-- @function to_binary
SELECT to_binary('abc');

-- @function try_to_binary
SELECT try_to_binary('abc');

-- @function to_unix_timestamp
SELECT to_unix_timestamp('2016-04-08 10:00:00');

-- @function unix_timestamp
SELECT unix_timestamp('2016-04-08 10:00:00');

-- @function schema_of_csv
SELECT schema_of_csv('1,abc', map('sep', ','));

-- @function approx_count_distinct
SELECT approx_count_distinct(col, 0.1) FROM VALUES (0), (1), (2), (0), (3) AS tab(col);

-- @function approx_percentile
SELECT approx_percentile(col, 0.5) FROM VALUES (0), (1), (2), (10) AS tab(col);

-- @function percentile_approx
SELECT percentile_approx(col, 0.5) FROM VALUES (0), (1), (2), (10) AS tab(col);

-- @function percentile
SELECT percentile(col, 0.5, f) FROM VALUES (0, 1), (10, 3) AS tab(col, f);

-- @function make_interval
SELECT make_interval(1, 2);

-- @function make_interval
SELECT make_interval(1, 2, 3, 4, 5);

-- @function make_dt_interval
SELECT make_dt_interval(1, 12);

-- @function make_dt_interval
SELECT make_dt_interval();

-- @function make_ym_interval
SELECT make_ym_interval();

-- cast aliases: a function call of one argument (FunctionRegistry.castAlias), never in the documented examples

-- @function int
SELECT int('12');

-- @function bigint
SELECT bigint('12');

-- @function smallint
SELECT smallint('12');

-- @function tinyint
SELECT tinyint('12');

-- @function float
SELECT float('1.5');

-- @function double
SELECT double('1.5');

-- @function decimal
SELECT decimal('1.5');

-- @function boolean
SELECT boolean('true');

-- @function string
SELECT string(12);

-- @function binary
SELECT binary('abc');

-- @function date
SELECT date('2024-01-01');

-- @function timestamp
SELECT timestamp('2024-01-01 10:00:00');

-- operators and special syntax called as functions

-- @function and
SELECT `and`(true, false);

-- @function or
SELECT `or`(true, false);

-- @function not
SELECT `not`(true);

-- @function div
SELECT div(7, 2);

-- @function extract
SELECT extract('year', DATE '2019-08-12');

-- @function overlay
SELECT overlay('Spark SQL', '_', 6);

-- @function overlay
SELECT overlay('Spark SQL', 'tructured', 2, 4);

-- arities the documented examples of these functions skip

-- @function hll_sketch_agg
SELECT hll_sketch_estimate(hll_sketch_agg(col)) FROM VALUES (1), (1), (2), (3) AS tab(col);

-- @function hll_union_agg
SELECT hll_sketch_estimate(hll_union_agg(sketch)) FROM (SELECT hll_sketch_agg(col) AS sketch FROM VALUES (1), (2) AS tab(col));

-- @function hll_union
SELECT hll_sketch_estimate(hll_union(hll_sketch_agg(col1, 12), hll_sketch_agg(col2, 10), true)) FROM VALUES (1, 4), (2, 5), (3, 6) AS tab(col1, col2);

-- @function lag
SELECT a, b, lag(b, 2, 0) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS tab(a, b);

-- @function lead
SELECT a, b, lead(b, 2) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS tab(a, b);

-- @function lead
SELECT a, b, lead(b, 1, -1) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS tab(a, b);

-- @function ntile
SELECT a, b, ntile() OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS tab(a, b);

-- @function make_interval
SELECT make_interval();

-- @function make_interval
SELECT make_interval(1);

-- @function make_interval
SELECT make_interval(1, 2, 3, 4);

-- @function make_interval
SELECT make_interval(1, 2, 3, 4, 5, 6);

-- @function map
SELECT map();

-- @function map
SELECT map(1, 'a');

-- @function map
SELECT map(1, 'a', 2, 'b', 3, 'c');

-- @function named_struct
SELECT named_struct('a', 1);

-- @function named_struct
SELECT named_struct('a', 1, 'b', 2);

-- @function try_aes_decrypt
SELECT try_aes_decrypt(unhex('83F16B2AA704794132802D248E6BFD4E380078182D1544813898AC97E709B28A94'), '0000111122223333');

-- @function try_aes_decrypt
SELECT try_aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS');

-- @function try_aes_decrypt
SELECT try_aes_decrypt(unbase64('AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4'), 'abcdefghijklmnop12345678ABCDEFGH', 'GCM', 'DEFAULT', 'This is an AAD mixed into the input');

-- @function window
SELECT a, window.start, count(*) AS cnt FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A1', '2021-01-01 00:04:30'), ('A2', '2021-01-01 00:01:00') AS tab(a, b) GROUP BY a, window(b, '10 minutes', '5 minutes', '2 minutes') ORDER BY a, start;

-- @function lag
SELECT a, b, lag(b, 2) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS tab(a, b);
