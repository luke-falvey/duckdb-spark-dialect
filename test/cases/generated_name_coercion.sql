-- @matrix spark.sql.ansi.enabled=false,true
-- Generated column names after Spark's type coercion rewrites (phase 7): each statement's names are compared with
-- Spark's, in both ANSI modes (BooleanEquality and StringLiteralCoercion are not ANSI rules).

-- DecimalPrecision.integralAndDecimalLiteral: an integral value compared (<, <=, >, >=) with a decimal literal
-- compares with the literal's floor or ceiling
SELECT 2 > 1.1, 1.1 < 2, 2 >= 1.1, 2 <= 1.1, 1.1 > 2, 2 > -1.1, 2L > 1.1, 2Y > 1.1;

-- no rewrite: equality, a DOUBLE literal, a written CAST, a decimal on both sides
SELECT 2 = 1.5, 2 <=> 1.5, 2 > 1.1D, 2 > CAST(1.1 AS DECIMAL(2,1)), 2.0 > 1.1;

-- TypeCoercion.BooleanEquality: a BOOLEAN literal equal to a numeric literal 1 or 0 (ANSI mode rejects the comparison)
SELECT true = 1, true <=> 1, false = 0, false <=> 0, true = 1.0D, true = 1.00, 1L = true, 0.0 = false;

SELECT true = 1.5D, true = 2, true = CAST(1 AS DECIMAL(10,0));

-- StringLiteralCoercion: a string days argument of date_add / date_sub is evaluated as an int (ANSI mode casts it)
SELECT date_add(DATE '2024-03-10', ' 2 '), date_sub(DATE '2024-03-10', '2'), dateadd(DATE '2024-03-10', '2');

-- a string literal cast to its own natural decimal type keeps its CAST; concat_ws of the separator alone
SELECT CAST('23.45' AS DECIMAL(4,2)), 23.45, concat_ws('-'), concat_ws('-', NULL);

-- a bare CURRENT_DATE in upper case; a string cast next to an interval literal
SELECT typeof(CURRENT_DATE), CAST('2017-12-11' AS STRING) + INTERVAL 2 DAY, INTERVAL 2 DAY + CAST('2017-12-11' AS STRING);

SELECT c - j, c + j FROM VALUES ('2011-05-06 07:08:09', INTERVAL '1' DAY) AS t(c, j);

-- a sign before parentheses is UnaryMinus of the literal; a sign written on the number is the literal's
SELECT -(1), - 1, -(1.5), -((2)), -(1) + 1, abs(-(3));

-- a lateral column alias reference (no column of the FROM clause has the name) is printed lateralAliasReference(x);
-- a column of the FROM clause takes precedence
SELECT 2 AS x, x * 2 AS y, y + x;

SELECT 1 AS a, a + 1, 3 AS b, b * 2 FROM VALUES (5) AS t(a);

-- a BigDecimal literal written with an exponent is named by its value; a number times a datetime difference (an
-- interval) puts the interval first
SELECT 0E5BD, 0E-5BD, 1e-2BD, 1.5E2BD, 12E-1BD, 3 * (TIMESTAMP '2019-10-15 10:11:12' - DATE '2019-10-15');

-- assert_true's default message holds the condition's toString: a cast of a literal is cast(v as type)
SELECT assert_true(boolean(1)), assert_true(CAST(1 AS BOOLEAN)), assert_true(1 < 2);

-- a DATE column plus or minus a day interval column is DateAdd(date, ExtractANSIIntervalDays(i)), the date first
SELECT d + i, i + d, d - i, d + h FROM VALUES (DATE '2024-03-10', INTERVAL '1' DAY, INTERVAL '1' HOUR) AS t(d, i, h);

-- a tuple IN a subquery: the values' struct names each field by the value's text, quoted; count(*) inside an
-- expression is count(1)
SELECT (1, NULL) IN (SELECT 1, 1), (a, b) IN (SELECT 1, 2) FROM VALUES (1, 2) AS t(a, b);

SELECT count(*) + 1, upper(CAST(count(*) AS STRING)) FROM VALUES (1), (2) AS t(a);

-- a DATE start value over integers: the merge lambda's acc + x / acc - x is DateAdd / DateSub
SELECT aggregate(array(1, 2), DATE '2024-01-01', (acc, x) -> acc + x), reduce(array(1, 2), DATE '2024-01-01', (acc, x) -> acc - x);

-- a chain of one logical operator written without groups is a balanced tree (AstBuilder.visitLogicalBinary)
SELECT 1 = 1 OR 1 = 2 OR 1 = 3 OR 1 = 4 OR 1 = 5, abs(1) = 1 AND abs(2) = 2 AND abs(3) = 3 AND abs(4) = 4, (1 = 1 OR 1 = 2) OR 1 = 3 OR 1 = 4;

-- lpad / rpad of a BINARY column: the default pad is X'00'; a written string pad
SELECT lpad(b, 5), rpad(b, 5, ' '), typeof(rpad(b, 5, ' ')), hex(rpad(b, 5, ' ')) FROM VALUES (X'41') AS t(b);

-- unary minus: the grammar folds the sign only into a number token right after it (number: MINUS? INTEGER_VALUE ...,
-- comments and whitespace between them allowed); a cast or a function form is UnaryMinus, (- ...) (live 3.5.10)
SELECT - CAST('NaN' AS DOUBLE), - CAST('1' AS INT), - DOUBLE('NaN'), - CAST(1.5 AS DOUBLE), - CAST(NULL AS INT);

SELECT -.5, -1.5BD, -1.5D, -1E0, -1Y, -0.0, -0.0D, -/* c */1, - - 1, - CAST('abc' AS STRING);

-- iff is not a Spark 3.5 function (FunctionRegistry has only if): UNRESOLVED_ROUTINE
SELECT iff(true, 1, 2);

SELECT IFF(1 > 0, 'a', 'b');

-- a nested bracketed comment or a line comment between the sign and the number (PEG review of fd9d39ad)
SELECT -/* a /* b */ c */1Y, - --c
1Y, -/* a */ /* b */ 1, -/* a /* b */ 1 */ (2);

-- iff, however it is called, is UNRESOLVED_ROUTINE; a column named iff is a column (PEG review of fd9d39ad)
SELECT `iff`(true, 1, 2);

SELECT main.iff(true, 1, 2);

SELECT iff FROM VALUES (1) t(iff);

SELECT (SELECT iff(true, 1, 2));

SELECT (SELECT iff(true, 1, 2) FROM missing_tbl);

SELECT iff(true, 1, 2) FROM missing_tbl;

SELECT nosuchfn(1), iff(true, 1, 2);

SELECT iff(true, 1, 2), nosuchcol;
