-- Correctness findings of the function sweeps (docs/perf-backlog.md item 12) left open by the first pass.
-- Golden results come from Spark 3.5 (test/make_golden.py).

-- ===== regexp_like / rlike with a NULL subject and an invalid pattern: NULL (Spark compiles the pattern lazily) =====

SELECT regexp_like(NULL, '[');

SELECT regexp_like(CAST(NULL AS STRING), '(');

SELECT rlike(NULL, '[');

SELECT NULL RLIKE '[';

SELECT regexp_like('a', '[');

SELECT regexp_like(s, '[') FROM VALUES (CAST(NULL AS STRING)) AS t(s);

SELECT regexp_like(s, '[') FROM VALUES ('a') AS t(s);

-- ===== named_struct with an empty field name =====

SELECT named_struct('a', 1, '', 2);

SELECT named_struct('', 1);

SELECT named_struct('a', 1, '', 2).a;

SELECT to_json(named_struct('', 1, 'b', 2));

-- ===== inline / explode with a wrong number of aliases =====

SELECT inline(array(struct(1, 'a'))) AS (x);

SELECT inline(array(struct(1, 'a'))) AS (x, y);

SELECT inline(array(struct(1, 'a'), struct(2, 'b'))) AS (x, y, z);

SELECT explode(array(1, 2)) AS (x, y);

-- ===== split with lookbehind =====

SELECT split('a1b2c', '(?<=[0-9])');

SELECT split('abc', '(?<!a)b');

SELECT split('aXbXc', '(?<=a)X');

SELECT split('a1b2c3', '(?<=[0-9])', 2);

SELECT regexp_replace('a1b2', '(?<=[a-z])[0-9]', '#');

SELECT regexp_extract('price: 100', '(?<=price: )([0-9]+)', 1);

SELECT 'abc' RLIKE '(?<=a)b';

-- ===== str_to_map: an entry without a key / value delimiter, empty keys =====

SELECT str_to_map('a:1,b', ',', ':');

SELECT str_to_map(':1,b:2', ',', ':');

SELECT str_to_map('a', 'a', ':');

SELECT str_to_map('a,,b', ',', ':');

SELECT str_to_map('', ',', ':');

SELECT map_keys(str_to_map('x=1;y', ';', '=')), map_values(str_to_map('x=1;y', ';', '='));

SELECT str_to_map('k:v', ',', ':')['k'], str_to_map('k', ',', ':')['k'];

-- ===== named_struct repeating a field name: values, to_json / to_csv / typeof, AMBIGUOUS_REFERENCE_TO_FIELDS on access =====

SELECT named_struct('a', 1, 'a', 2).a;

SELECT named_struct('a', 1, 'A', 2).a;

SELECT named_struct('a', 1, 'a', 2).A;

SELECT to_json(named_struct('a', 1, 'A', 2));

SELECT typeof(named_struct('a', 1, 'a', 2));

SELECT cast(named_struct('a', 1, 'a', 2) AS string);

SELECT named_struct('a', 1, 'a', 2) = named_struct('a', 1, 'a', 2);

SELECT to_csv(named_struct('a', 1, 'A', 2));

SELECT inline(array(named_struct('a', 1, 'a', 2)));

SELECT s.* FROM (SELECT named_struct('a', 1, 'a', 2) AS s);

SELECT s.b FROM (SELECT named_struct('a', 1, 'a', 2, 'b', 3) AS s);

SELECT to_csv(named_struct('a', 1, 'a', 2));

-- ===== named_struct field names: any foldable STRING built-in (Expression.foldable), not a RuntimeReplaceable one =====

SELECT named_struct(lower('A'), 1);

SELECT named_struct(concat('a', 'b'), 1);

SELECT named_struct('a' || 'b', 1);

SELECT named_struct(substr('abc', 1, 1), 1, trim(' x '), 2);

SELECT named_struct(format_string('%s', 'q'), 1);

SELECT named_struct(upper(cast(1 AS string)), 1);

SELECT named_struct(coalesce(NULL, 'b'), 1);

SELECT named_struct(named_struct('x', 'a').x, 1);

SELECT named_struct(ifnull(NULL, 'x'), 1);

SELECT named_struct(nvl('a', 'b'), 1);

SELECT named_struct(nvl2(1, 'a', 'b'), 1);

SELECT named_struct(nullif('a', 'b'), 1);

SELECT named_struct(left('abc', 1), 1);

SELECT named_struct(uuid(), 1);

SELECT named_struct((SELECT 'a'), 1);

SELECT named_struct(lower(NULL), 1);

-- ===== regexp_replace: the position must be foldable (RegExpReplace.checkInputDataTypes, NON_FOLDABLE_INPUT; args_sweep
-- seed 9122). A column or a scalar subquery is rejected, a constant expression is not. The lenient dialect accepts it =====
SELECT regexp_replace('100-200', '(\\d+)', 'num', x) FROM VALUES (-128Y), (2), (NULL), (-128Y) AS t(x);

SELECT regexp_replace('100-200', '(\\d+)', 'num', (SELECT 2));

SELECT regexp_replace('100-200', '(\\d+)', 'num', 1 + 1);

SELECT regexp_replace(s, '(\\d+)', 'num', 2) FROM VALUES ('100-200') AS t(s);
