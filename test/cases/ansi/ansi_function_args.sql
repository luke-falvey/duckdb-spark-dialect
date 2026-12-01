-- @config spark.sql.ansi.enabled=true
-- ANSI mode's implicit casts of function arguments (ImplicitCastInputTypes): a string converts to the parameter type
-- with ANSI semantics, so a malformed string is CAST_INVALID_INPUT when the query runs; elt out of range raises

SELECT abs('-1.5'), sqrt('4'), negative('2'), positive('3'), ceil('1.2'), floor('1.8'), round('2.5'), bround('2.5'), sign('-3');

SELECT abs('a');

SELECT sqrt('x');

SELECT negative('x');

SELECT ceil('x');

SELECT round('x');

SELECT bround('x', 1);

SELECT nanvl('abc', 1D);

SELECT nanvl(CAST('NaN' AS DOUBLE), '2'), isnan('NaN'), log(10, '100'), pow('2', 3), atan2('1', 1D), hypot('3', '4');

SELECT pow('a', 2);

SELECT bin('a');

SELECT bin('5'), chr('65'), char('66');

SELECT elt(2, 'a', 'b'), elt(NULL, 'a', 'b');

SELECT elt(3, 'a', 'b');

SELECT elt(0, 'a', 'b');

SELECT elt(x, 'a', 'b') FROM VALUES (1), (5) AS t(x);
