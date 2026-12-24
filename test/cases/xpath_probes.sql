-- XPath paths at the edge of Xalan's tokenizer and grammar (names with unusual characters, operators between
-- paths, malformed expressions), each through xpath_int and xpath_string; then the integral narrowings
-- (Double.intValue / longValue / shortValue), xpath_float, and NULL / empty / column inputs.

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a and b');

SELECT xpath_string('<a><b>b</b></a>', 'a and b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a / b');

SELECT xpath_string('<a><b>b</b></a>', 'a / b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a | b');

SELECT xpath_string('<a><b>b</b></a>', 'a | b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'count( a )');

SELECT xpath_string('<a><b>b</b></a>', 'count( a )');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a - b');

SELECT xpath_string('<a><b>b</b></a>', 'a - b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'sum(a/b) - 1');

SELECT xpath_string('<a><b>b</b></a>', 'sum(a/b) - 1');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b[last()]');

SELECT xpath_string('<a><b>b</b></a>', 'a/b[last()]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'child::a');

SELECT xpath_string('<a><b>b</b></a>', 'child::a');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b[. = 1]');

SELECT xpath_string('<a><b>b</b></a>', 'a/b[. = 1]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a != b');

SELECT xpath_string('<a><b>b</b></a>', 'a != b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a mod 2');

SELECT xpath_string('<a><b>b</b></a>', 'a mod 2');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a div 2');

SELECT xpath_string('<a><b>b</b></a>', 'a div 2');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'not(a)');

SELECT xpath_string('<a><b>b</b></a>', 'not(a)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'concat(a, b)');

SELECT xpath_string('<a><b>b</b></a>', 'concat(a, b)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b[position() < 2]');

SELECT xpath_string('<a><b>b</b></a>', 'a/b[position() < 2]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a or b');

SELECT xpath_string('<a><b>b</b></a>', 'a or b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a * 2');

SELECT xpath_string('<a><b>b</b></a>', 'a * 2');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '..');

SELECT xpath_string('<a><b>b</b></a>', '..');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/..');

SELECT xpath_string('<a><b>b</b></a>', 'a/..');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'string(a)');

SELECT xpath_string('<a><b>b</b></a>', 'string(a)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a[ b ]');

SELECT xpath_string('<a><b>b</b></a>', 'a[ b ]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a [1]');

SELECT xpath_string('<a><b>b</b></a>', 'a [1]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'count(a) > 0');

SELECT xpath_string('<a><b>b</b></a>', 'count(a) > 0');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a%b');

SELECT xpath_string('<a><b>b</b></a>', 'a%b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a{b');

SELECT xpath_string('<a><b>b</b></a>', 'a{b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a~b');

SELECT xpath_string('<a><b>b</b></a>', 'a~b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a`b');

SELECT xpath_string('<a><b>b</b></a>', 'a`b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a&b');

SELECT xpath_string('<a><b>b</b></a>', 'a&b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a-b');

SELECT xpath_string('<a><b>b</b></a>', 'a-b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a#b');

SELECT xpath_string('<a><b>b</b></a>', 'a#b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a;b');

SELECT xpath_string('<a><b>b</b></a>', 'a;b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a?');

SELECT xpath_string('<a><b>b</b></a>', 'a?');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b[1]');

SELECT xpath_string('<a><b>b</b></a>', 'a/b[1]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '//b');

SELECT xpath_string('<a><b>b</b></a>', '//b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b/text()');

SELECT xpath_string('<a><b>b</b></a>', 'a/b/text()');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/@x');

SELECT xpath_string('<a><b>b</b></a>', 'a/@x');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '1 + 2');

SELECT xpath_string('<a><b>b</b></a>', '1 + 2');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '-1');

SELECT xpath_string('<a><b>b</b></a>', '-1');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '.5');

SELECT xpath_string('<a><b>b</b></a>', '.5');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/*');

SELECT xpath_string('<a><b>b</b></a>', 'a/*');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a//b');

SELECT xpath_string('<a><b>b</b></a>', 'a//b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '%a');

SELECT xpath_string('<a><b>b</b></a>', '%a');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/%');

SELECT xpath_string('<a><b>b</b></a>', 'a/%');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '{a}');

SELECT xpath_string('<a><b>b</b></a>', '{a}');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b\\c');

SELECT xpath_string('<a><b>b</b></a>', 'a/b\\c');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '\\a');

SELECT xpath_string('<a><b>b</b></a>', '\\a');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a,b');

SELECT xpath_string('<a><b>b</b></a>', 'a,b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'count(a,b)');

SELECT xpath_string('<a><b>b</b></a>', 'count(a,b)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '(a,b)');

SELECT xpath_string('<a><b>b</b></a>', '(a,b)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'sum(a/b),1');

SELECT xpath_string('<a><b>b</b></a>', 'sum(a/b),1');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '1e3');

SELECT xpath_string('<a><b>b</b></a>', '1e3');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '2a');

SELECT xpath_string('<a><b>b</b></a>', '2a');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/1b');

SELECT xpath_string('<a><b>b</b></a>', 'a/1b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '1.5e2');

SELECT xpath_string('<a><b>b</b></a>', '1.5e2');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b[1e2]');

SELECT xpath_string('<a><b>b</b></a>', 'a/b[1e2]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a b');

SELECT xpath_string('<a><b>b</b></a>', 'a b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a/b c');

SELECT xpath_string('<a><b>b</b></a>', 'a/b c');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a!b');

SELECT xpath_string('<a><b>b</b></a>', 'a!b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a^b');

SELECT xpath_string('<a><b>b</b></a>', 'a^b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a"b');

SELECT xpath_string('<a><b>b</b></a>', 'a"b');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a]');

SELECT xpath_string('<a><b>b</b></a>', 'a]');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a[');

SELECT xpath_string('<a><b>b</b></a>', 'a[');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', 'a)');

SELECT xpath_string('<a><b>b</b></a>', 'a)');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '(a');

SELECT xpath_string('<a><b>b</b></a>', '(a');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', ' ');

SELECT xpath_string('<a><b>b</b></a>', ' ');

SELECT xpath_int('<a x="1"><b>1</b><b>2</b></a>', '~a');

SELECT xpath_string('<a><b>b</b></a>', '~a');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[1]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[2]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[3]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[4]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[5]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[6]');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '1 div 0');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '-1 div 0');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '0 div 0');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/zz');

SELECT xpath_int('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '70000 * 1');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[1]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[2]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[3]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[4]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[5]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[6]');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '1 div 0');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '-1 div 0');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '0 div 0');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/zz');

SELECT xpath_long('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '70000 * 1');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[1]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[2]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[3]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[4]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[5]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[6]');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '1 div 0');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '-1 div 0');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '0 div 0');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/zz');

SELECT xpath_short('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '70000 * 1');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[1]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[2]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[3]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[4]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[5]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[6]');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '1 div 0');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '-1 div 0');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '0 div 0');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/zz');

SELECT xpath_float('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '70000 * 1');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[1]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[2]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[3]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[4]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[5]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/b[6]');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '1 div 0');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '-1 div 0');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '0 div 0');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', 'a/zz');

SELECT xpath_double('<a><b>3000000000</b><b>-3000000000</b><b>40000</b><b>-2.7</b><b>1e3</b><b>99999999999999999999</b></a>', '70000 * 1');

SELECT xpath(NULL, 'a');

SELECT xpath('<a/>', NULL);

SELECT xpath('', 'a');

SELECT xpath('<a>1</a>', '');

SELECT xpath(x, p) FROM VALUES ('<a><b>1</b><b>2</b></a>', 'a/b'), ('<a>7</a>', 'a'), (NULL, 'a'), ('<r><n>5</n></r>', 'sum(r/n) + 1'), ('<a/>', '') AS t(x, p);

SELECT xpath_string(NULL, 'a');

SELECT xpath_string('<a/>', NULL);

SELECT xpath_string('', 'a');

SELECT xpath_string('<a>1</a>', '');

SELECT xpath_string(x, p) FROM VALUES ('<a><b>1</b><b>2</b></a>', 'a/b'), ('<a>7</a>', 'a'), (NULL, 'a'), ('<r><n>5</n></r>', 'sum(r/n) + 1'), ('<a/>', '') AS t(x, p);

SELECT xpath_int(NULL, 'a');

SELECT xpath_int('<a/>', NULL);

SELECT xpath_int('', 'a');

SELECT xpath_int('<a>1</a>', '');

SELECT xpath_int(x, p) FROM VALUES ('<a><b>1</b><b>2</b></a>', 'a/b'), ('<a>7</a>', 'a'), (NULL, 'a'), ('<r><n>5</n></r>', 'sum(r/n) + 1'), ('<a/>', '') AS t(x, p);

SELECT xpath_boolean(NULL, 'a');

SELECT xpath_boolean('<a/>', NULL);

SELECT xpath_boolean('', 'a');

SELECT xpath_boolean('<a>1</a>', '');

SELECT xpath_boolean(x, p) FROM VALUES ('<a><b>1</b><b>2</b></a>', 'a/b'), ('<a>7</a>', 'a'), (NULL, 'a'), ('<r><n>5</n></r>', 'sum(r/n) + 1'), ('<a/>', '') AS t(x, p);

SELECT xpath_double(NULL, 'a');

SELECT xpath_double('<a/>', NULL);

SELECT xpath_double('', 'a');

SELECT xpath_double('<a>1</a>', '');

SELECT xpath_double(x, p) FROM VALUES ('<a><b>1</b><b>2</b></a>', 'a/b'), ('<a>7</a>', 'a'), (NULL, 'a'), ('<r><n>5</n></r>', 'sum(r/n) + 1'), ('<a/>', '') AS t(x, p);

SELECT x, xpath(x, 'a/b/text()') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT x, xpath_string(x, 'a/b') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT x, xpath_int(x, 'sum(a/b) + count(//b)') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT x, xpath_boolean(x, 'a/b[2]') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT x, xpath_double(x, 'a/b[last()] div 2') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT x, xpath_short(x, '-a/b') FROM VALUES ('<a><b>1</b><b>2</b></a>'), ('<a><b>7</b></a>'), (NULL), ('') , ('<a><b>x</b><b>-3.5</b><b>4</b></a>') AS t(x) ORDER BY x;

SELECT xpath('<a><b>1</b><b>2</b></a>', 'a/b/text()'), xpath('<a><b>1</b><b>2</b></a>', 'a/b');

SELECT xpath_string('<a><b>1</b>', 'a');

SELECT xpath_string('<a>&foo;</a>', 'a');

SELECT xpath_string('not xml', 'a');

SELECT xpath_string('<a></b>', 'a');

SELECT xpath_string('<?xml version="1.0"?><!DOCTYPE a><a>d</a>', 'a');

SELECT xpath_string('<a>x</a><b/>', 'a');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(a/b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(a)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(descendant::b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(.//b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(/descendant::b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(a//b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[@x])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[1])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[@x != 2])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[true()])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b["s"])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[(@x)])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[last() > 0])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//b[count(.) = 1])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//text())');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//c/text())');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(/descendant::text())');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//text()[1])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//processing-instruction())');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//*/self::b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(//node()/b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'local-name(//*[2])');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(/descendant-or-self::node()/b)');

SELECT xpath_int('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'count(self::node()//b)');

SELECT xpath('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', '//text()');

SELECT xpath('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'a/c/text()');

SELECT xpath('<p:a><p:b x="1">1</p:b><b x="1">2</b><c><?p d?><?q e?><![CDATA[z]]><!--m-->t</c><c><![CDATA[y]]>u</c></p:a>', 'a/c/node()');

SELECT xpath('<a z="1" b="2" A="3" a:c="4" _="5" p:x="6"/>', 'a/@*');

SELECT xpath('<a z="1" b="2" A="3" a:c="4" _="5" p:x="6"/>', 'a/@x');

SELECT xpath('<a z="1" b="2" A="3" a:c="4" _="5" p:x="6"/>', 'a/@c');

SELECT xpath_string('<a z="1" b="2" A="3" a:c="4" _="5" p:x="6"/>', 'name(a/@*[1])');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', '(a) | b');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a | (b)');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', '1 | a');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a | count(a)');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', '(a)[1] | b');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'c | (a)/b');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a | "s"');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a | $v');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a | id("x")');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', '-.-');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', '.a');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'a/..b');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'count(p: a)');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'count(p :*)');

SELECT xpath_string('<a><b>1</b><c>2</c></a>', 'count(//parent::p: a//b)');

SELECT xpath('', 'a/b') AS a, xpath('<a><b>1</b><b>2</b></a>', '') AS b, xpath_string('', 'a') AS c, xpath_boolean('<a/>', '') AS d, xpath_int('', 'sum(a/b)') AS e, xpath_long('<a><b>1</b></a>', '') AS f, xpath_double('', 'a') AS g, xpath_number('<a/>', '') AS h, xpath_short('', 'a') AS i, xpath_float('', 'a') AS j;

SELECT xpath_float(x, 'sum(a/b)') FROM VALUES (''), ('<a><b>1</b><b>2</b></a>'), (NULL) AS t(x);

SELECT xpath_int('<a><b>1</b></a>', ' ');

SELECT xpath('<a><b>1</b></a>', ' ');

SELECT xpath_int('<a><b>1</b><b>2</b></a>', 'a\\b');

SELECT xpath_double('<a><b>1</b><b>2</b></a>', '1e3');

SELECT xpath_string('<a><b>b</b><c>cc</c></a>', 'a,b,,c,');

SELECT xpath('<a><b>b1</b><b>b2</b></a>', 'a b');

SELECT xpath_boolean('<a><b>1</b></a>', 'a!b');

SELECT xpath_long('<a><b>1</b><b>2</b></a>', '%_');

SELECT xpath_int('<a><b>1</b></a>', 'a%b') AS a, xpath_int('<a><b>1</b></a>', 'a{b') AS b, xpath_int('<a><b>1</b></a>', 'a~b') AS c;

SELECT xpath_int('<a><b>1</b></a>', 'a#b') AS a, xpath_int('<a><b>1</b></a>', 'a;b') AS b, xpath_string('<a><b>1</b></a>', 'a?') AS c, xpath_string('<é>1</é>', 'é') AS d;

SELECT xpath('', 'a'), xpath('<a>1</a>', ''), xpath('', '');

SELECT xpath_string('', 'a'), xpath_string('<a>1</a>', ''), xpath_string('', '');

SELECT xpath_boolean('', 'a'), xpath_boolean('<a>1</a>', ''), xpath_boolean('', '');

SELECT xpath_int('', 'a'), xpath_int('<a>1</a>', ''), xpath_int('', '');

SELECT xpath_long('', 'a'), xpath_long('<a>1</a>', ''), xpath_long('', '');

SELECT xpath_short('', 'a'), xpath_short('<a>1</a>', ''), xpath_short('', '');

SELECT xpath_float('', 'a'), xpath_float('<a>1</a>', ''), xpath_float('', '');

SELECT xpath_double('', 'a'), xpath_double('<a>1</a>', ''), xpath_double('', '');

SELECT xpath_number('', 'a'), xpath_number('<a>1</a>', ''), xpath_number('', '');
