-- Operand types of the comparison and arithmetic operators that Spark 3.5's analyzer rejects: both dialects reject
-- them (the lenient dialect rejects what Spark rejects), and their accepted neighbours.

-- ordering a boolean against a number (BooleanEquality is for = and <=> only)
SELECT 1 <= true;

SELECT true > 1L;

SELECT 2.5D < false;

SELECT 1 = true AS a, 0 <=> false AS b, true = 1L AS c;

SELECT '1' < true AS a, 'true' = true AS b;

-- a MAP is neither orderable nor comparable, also next to NULL or inside a struct
SELECT map(1, 1) = map(1, 1);

SELECT map(1, 1) <=> NULL;

SELECT NULL < map(1, 1);

SELECT named_struct('m', map(1, 1)) = named_struct('m', map(1, 1));

SELECT array(1) = array(1), named_struct('a', 1) < named_struct('a', 2);

-- / and % take numbers and strings (and / an interval divided by one)
SELECT 1 / true;

SELECT true / true;

SELECT NULL / DATE'2020-01-01';

SELECT 1.0D % true;

SELECT '1' % true;

SELECT 7 / '2', 7 % '2', INTERVAL 4 DAY / 2;

-- date +/- days take an INT
SELECT DATE'2020-01-01' + 1L;

SELECT DATE'2020-01-01' - 1L;

SELECT 1L + DATE'2020-01-01';

SELECT DATE'2020-01-01' + 1, DATE'2020-01-01' - 1, 1 + DATE'2020-01-01';

-- +, - and * are no collection operators
SELECT array(1) + array(1);

SELECT array(1) * array(2);

SELECT named_struct('a', 1) - named_struct('a', 1);

-- aggregate / reduce: the merge function's type must equal the zero's (equalsStructurally: fields by position)
SELECT aggregate(array(1.5D), 0, (acc, x) -> acc + x);

SELECT aggregate(array('1', 2), 0, (acc, x) -> acc + x);

SELECT aggregate(array(' ', 2, 3), (0 AS sum, 0 AS n), (acc, x) -> named_struct('n', acc.n + 1, 'sum', acc.sum + x));

SELECT aggregate(array(1, 2, 3), (0 AS sum, 0 AS n), (acc, x) -> named_struct('n', acc.n + 1, 'sum', acc.sum + x)) AS a;

SELECT aggregate(array(1, 2), named_struct('a', 0), (acc, x) -> named_struct('a', acc.a + x)) AS a;

SELECT aggregate(array(1, 2), 0, (a, x) -> a + x, a -> a * 10) AS a;

-- a map next to another type: the operand types differ first
SELECT map('a', 1) = 2;
