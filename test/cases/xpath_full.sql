-- XPath 1.0 through the xpath family (Spark 3.5.10: javax.xml.xpath over a non-namespace-aware DOM, UDFXPathUtil):
-- operators and precedence, number / string / boolean conversions, node-set comparisons, location paths with
-- predicates, every axis, the core function library, text / comment / processing-instruction nodes, CDATA, and
-- the errors of invalid expressions.

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 + 2 * 3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 + 2 * 3');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 + 2 * 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '(1 + 2) * 3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '(1 + 2) * 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 div 2');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 div 2');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 mod 3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 mod 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-7 mod 3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-7 mod 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 mod -3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '7 mod -3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '5.5 mod 2');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '5.5 mod 2');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 0');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 0');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 0');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-1 div 0');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-1 div 0');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0 div 0');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0 div 0');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0 div 0');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '- - 3');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '- - 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-(2 - 5)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-(2 - 5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 = 1');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 = 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 = 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 != 1');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 != 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 != 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 and 2 < 1');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 and 2 < 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 and 2 < 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 or 2 < 1');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 or 2 < 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 < 2 or 2 < 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '2 > 1 = true()');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '2 > 1 = true()');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 <= 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '2 >= 3');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'a\' = \'a\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'a\' != \'b\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'2\' = 2');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'2.0\' = 2');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'true() = 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'false() = \'\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'abc\' < \'abd\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '\'10\' > \'9\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '3 > 2 > 1');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 + 1 = 2 and 3 - 1 = 2');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0.1 + 0.2');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0.1 + 0.2');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '.5 + 1.');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '.5 + 1.');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1000000 * 1000000');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '100000000000000000000000');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0.000001');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0.0000001 * 3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-0');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d = 4');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d = 5');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d != 4');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d > 5');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d < 4');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c = //b');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c = \'c2\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c != \'c2\'');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d = true()');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//zz = false()');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//zz = //zz');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//zz != 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//b | //d)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//b | //d)');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d | //b');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '(//c | //b)[1]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//d)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//d)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//c)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//c)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//zz)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//zz)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//*)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//*)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//node())');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//node())');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d + 1');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d + 1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d * //d');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d * //d');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-//d');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-//d');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[1] div //d[2]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b[2]/c[1]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b[2]/c[1]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[last()]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[last()]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[position() = 2]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[position() > 1]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[@id = 2]/c');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[@x]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[not(@x)]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[c = "c3"]/@id');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[count(c) = 2]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/*[3]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/*[last() - 1]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[2]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '(//c)[2]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[1]/c | //b[2]/c[2]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b[c][2]/@id');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[.="b1c1"]/@id');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[. > 4]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//*[self::d or self::e][last()]');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b[1][@id = 2]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[true()]');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[0]');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[1.5]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b["x"]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a//c');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b//text()');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '/a/d');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '/');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '/');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '/*');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//@*');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b/@*');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b/@id[. = 2]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '.');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', './a/d');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c/..');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c/../@id');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//@id/..');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/b/c/../../d[1]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//e/text()');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c/parent::*');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[1]/ancestor::*');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'name(//c[1]/ancestor::*[1])');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[3]/ancestor-or-self::*');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//c[3]/ancestor-or-self::node())');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/child::b');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/descendant::c');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/descendant-or-self::*');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[1]/following-sibling::*');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[2]/preceding-sibling::*[1]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'name(//d[2]/preceding-sibling::*[last()])');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[1]/following::c');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[1]/preceding::c');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[1]/preceding::c[1]');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c[2]/following::*[1]');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b/attribute::id');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b/self::b');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b/self::c');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//namespace::*)');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//c/self::node()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(a/b/following-sibling::node())');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//@id/parent::*)');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//@id/following-sibling::*');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//@id/following::*)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'last()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'position()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(a/b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'name(a/*[1])');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'local-name(//b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'namespace-uri(//b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'name()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'name(//@id)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string(//b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string(1)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string(true())');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'concat("x", //d, 1, true())');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'concat(//c, "-", //c[2])');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'starts-with("abc", "ab")');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'starts-with("abc", "")');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'contains(//b[2], "c2")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring-before("1999/04/01", "/")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring-after("1999/04/01", "/")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring-after("abc", "x")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 2, 3)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 2)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 1.5, 2.6)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 0, 3)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 0 div 0, 3)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", 1, 0 div 0)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", -42, 1 div 0)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("12345", -1 div 0, 1 div 0)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string-length("abc")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string-length("abc")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string-length()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'string-length(//b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'normalize-space("  a   b  ")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'translate("bar", "abc", "ABC")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'translate("--aaa--", "abc-", "ABC")');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'boolean(0)');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'boolean("")');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'boolean(//zz)');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'not(//zz)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'true()');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'true()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'false()');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'false()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("12")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("12")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("  12 ")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("+1")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("1e3")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("-.5")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number("abc")');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number(true())');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number(//d)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'number()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'floor(2.5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'floor(-2.5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'ceiling(2.1)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'ceiling(-2.1)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'ceiling(-2.1)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(2.5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(-2.5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(-0.5)');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(-0.5)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(0 div 0)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'round(1 div 0)');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'id("1")');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'lang("en")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(//c[contains(., "c")])');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum(//d) div count(//d)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[starts-with(., "b2")]/@id');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/t');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'normalize-space(r/t)');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/text()');

SELECT xpath('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/text()');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'count(r/node())');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/comment()');

SELECT xpath('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/comment()');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/processing-instruction()');

SELECT xpath('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/processing-instruction()');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/processing-instruction("pi")');

SELECT xpath('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/processing-instruction("zz")');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'name(r/processing-instruction())');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'name(r/comment())');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'sum(r/n)');

SELECT xpath_double('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'sum(r/n)');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/n[. < 0]');

SELECT xpath('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r/n[number(.) = number(.)]');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'count(r/n[string(number(.)) = "NaN"])');

SELECT xpath_string('<r><!--cm--><?pi data?><t>  x  y  </t>tail<n>3</n><n>-2</n><n>abc</n></r>', 'r');

SELECT xpath_boolean('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', 'lang("en")');

SELECT xpath_string('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', '//t[lang("fr")]');

SELECT xpath_boolean('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', '//u[lang("en")]');

SELECT xpath_boolean('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', '//u[lang("EN-us")]');

SELECT xpath_boolean('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', '//t[lang("en")]');

SELECT xpath('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', '//@*');

SELECT xpath_string('<r xml:lang=\'en-US\'><s xml:lang=\'fr\'><t>q</t></s><u/></r>', 'name(//@*[1])');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'p:a/p:b');

SELECT xpath('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'p:a/p:b');

SELECT xpath('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', '*/*');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'name(*)');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'local-name(*)');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'local-name(*/@*)');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'namespace-uri(*)');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'count(*/@*)');

SELECT xpath('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', '*/@*');

SELECT xpath_string('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'name(*/@*[1])');

SELECT xpath_boolean('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', '*/c');

SELECT xpath_boolean('<p:a xmlns:p=\'u\' p:x=\'1\'><p:b>v</p:b><c/></p:a>', 'p:*');

SELECT xpath_string('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'a');

SELECT xpath('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'a/text()');

SELECT xpath_string('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'count(a/text())');

SELECT xpath_string('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'string(a/text()[1])');

SELECT xpath_string('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'a/text()[2]');

SELECT xpath('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'a/text()[2]');

SELECT xpath_string('<a>x<![CDATA[y]]>z<b/>w &amp; &#65;&#x42;</a>', 'string-length(a)');

SELECT xpath_string('<a>\n <b>1</b>\n <b>2</b>\n</a>', 'count(a/node())');

SELECT xpath_string('<a>\n <b>1</b>\n <b>2</b>\n</a>', 'a/b[2]');

SELECT xpath('<a>\n <b>1</b>\n <b>2</b>\n</a>', 'a/text()');

SELECT xpath_double('<a>\n <b>1</b>\n <b>2</b>\n</a>', 'sum(a/b)');

SELECT xpath_int('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//d[2]');

SELECT xpath_int('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 0');

SELECT xpath_int('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '0 div 0');

SELECT xpath_int('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '-2.7');

SELECT xpath_int('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '10000000000');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 div 3');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '"x"');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'true()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'count(1)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'sum("x")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '$x');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'foo()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a[');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a/');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1e3');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'child::');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'bogus::a');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'concat("a")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'substring("a")');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b[');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '(1');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 +');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '@');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'a//');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '"abc');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '//b)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '1 2');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'not()');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', 'last(1)');

SELECT xpath_string('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '');

SELECT xpath_double('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '');

SELECT xpath_boolean('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '');

SELECT xpath('<a><b id=\'1\' x=\'p\'>b1<c>c1</c></b><b id=\'2\'>b2<c>c2</c><c>c3</c></b><d>4</d><d>5.5</d><e/></a>', '');
