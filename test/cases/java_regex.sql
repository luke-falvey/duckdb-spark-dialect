-- java.util.regex: what the regexp functions read as Java 17 does and RE2 does not (src/spark_java_regex.cpp).
-- Patterns that do not compile are at the end; the generated ones are from test/fuzz/java_regex.py
SELECT regexp_extract('ab\n', 'b$', 0), 'ab\n' RLIKE 'b$', regexp_replace('ab\n', 'b$', '#'), split('ab\n', 'b$'), regexp_count('ab\n', 'b$'), regexp_instr('ab\n', 'b$'), regexp_substr('ab\n', 'b$'), regexp_extract_all('ab\n', 'b$', 0);

SELECT regexp_extract('ab\u000d\n', 'b$', 0), 'ab\u000d\n' RLIKE 'b$', regexp_replace('ab\u000d\n', 'b$', '#'), split('ab\u000d\n', 'b$'), regexp_count('ab\u000d\n', 'b$'), regexp_instr('ab\u000d\n', 'b$'), regexp_substr('ab\u000d\n', 'b$'), regexp_extract_all('ab\u000d\n', 'b$', 0);

SELECT regexp_extract('ab\n', 'b\\Z', 0), 'ab\n' RLIKE 'b\\Z', regexp_replace('ab\n', 'b\\Z', '#'), split('ab\n', 'b\\Z'), regexp_count('ab\n', 'b\\Z'), regexp_instr('ab\n', 'b\\Z'), regexp_substr('ab\n', 'b\\Z'), regexp_extract_all('ab\n', 'b\\Z', 0);

SELECT regexp_extract('ab\n', 'b\\z', 0), 'ab\n' RLIKE 'b\\z', regexp_replace('ab\n', 'b\\z', '#'), split('ab\n', 'b\\z'), regexp_count('ab\n', 'b\\z'), regexp_instr('ab\n', 'b\\z'), regexp_substr('ab\n', 'b\\z'), regexp_extract_all('ab\n', 'b\\z', 0);

SELECT regexp_extract('a\u000db\u000d\nc', '(?m)^b$', 0), 'a\u000db\u000d\nc' RLIKE '(?m)^b$', regexp_replace('a\u000db\u000d\nc', '(?m)^b$', '#'), split('a\u000db\u000d\nc', '(?m)^b$'), regexp_count('a\u000db\u000d\nc', '(?m)^b$'), regexp_instr('a\u000db\u000d\nc', '(?m)^b$'), regexp_substr('a\u000db\u000d\nc', '(?m)^b$'), regexp_extract_all('a\u000db\u000d\nc', '(?m)^b$', 0);

SELECT regexp_extract('ab\u2028', '(?m)b$', 0), 'ab\u2028' RLIKE '(?m)b$', regexp_replace('ab\u2028', '(?m)b$', '#'), split('ab\u2028', '(?m)b$'), regexp_count('ab\u2028', '(?m)b$'), regexp_instr('ab\u2028', '(?m)b$'), regexp_substr('ab\u2028', '(?m)b$'), regexp_extract_all('ab\u2028', '(?m)b$', 0);

SELECT regexp_extract('a\u000db', 'a.b', 0), 'a\u000db' RLIKE 'a.b', regexp_replace('a\u000db', 'a.b', '#'), split('a\u000db', 'a.b'), regexp_count('a\u000db', 'a.b'), regexp_instr('a\u000db', 'a.b'), regexp_substr('a\u000db', 'a.b'), regexp_extract_all('a\u000db', 'a.b', 0);

SELECT regexp_extract('a\u0085b', 'a.b', 0), 'a\u0085b' RLIKE 'a.b', regexp_replace('a\u0085b', 'a.b', '#'), split('a\u0085b', 'a.b'), regexp_count('a\u0085b', 'a.b'), regexp_instr('a\u0085b', 'a.b'), regexp_substr('a\u0085b', 'a.b'), regexp_extract_all('a\u0085b', 'a.b', 0);

SELECT regexp_extract('a\nb', 'a.b', 0), 'a\nb' RLIKE 'a.b', regexp_replace('a\nb', 'a.b', '#'), split('a\nb', 'a.b'), regexp_count('a\nb', 'a.b'), regexp_instr('a\nb', 'a.b'), regexp_substr('a\nb', 'a.b'), regexp_extract_all('a\nb', 'a.b', 0);

SELECT regexp_extract('a\nb', '(?s)a.b', 0), 'a\nb' RLIKE '(?s)a.b', regexp_replace('a\nb', '(?s)a.b', '#'), split('a\nb', '(?s)a.b'), regexp_count('a\nb', '(?s)a.b'), regexp_instr('a\nb', '(?s)a.b'), regexp_substr('a\nb', '(?s)a.b'), regexp_extract_all('a\nb', '(?s)a.b', 0);

SELECT regexp_extract('abcb', '[a-z&&[^b]]+', 0), 'abcb' RLIKE '[a-z&&[^b]]+', regexp_replace('abcb', '[a-z&&[^b]]+', '#'), split('abcb', '[a-z&&[^b]]+'), regexp_count('abcb', '[a-z&&[^b]]+'), regexp_instr('abcb', '[a-z&&[^b]]+'), regexp_substr('abcb', '[a-z&&[^b]]+'), regexp_extract_all('abcb', '[a-z&&[^b]]+', 0);

SELECT regexp_extract('axbz', '[a-c[x-z]]+', 0), 'axbz' RLIKE '[a-c[x-z]]+', regexp_replace('axbz', '[a-c[x-z]]+', '#'), split('axbz', '[a-c[x-z]]+'), regexp_count('axbz', '[a-c[x-z]]+'), regexp_instr('axbz', '[a-c[x-z]]+'), regexp_substr('axbz', '[a-c[x-z]]+'), regexp_extract_all('axbz', '[a-c[x-z]]+', 0);

SELECT regexp_extract('aaab', 'a++b', 0), 'aaab' RLIKE 'a++b', regexp_replace('aaab', 'a++b', '#'), split('aaab', 'a++b'), regexp_count('aaab', 'a++b'), regexp_instr('aaab', 'a++b'), regexp_substr('aaab', 'a++b'), regexp_extract_all('aaab', 'a++b', 0);

SELECT regexp_extract('a', 'a?+a', 0), 'a' RLIKE 'a?+a', regexp_replace('a', 'a?+a', '#'), split('a', 'a?+a'), regexp_count('a', 'a?+a'), regexp_instr('a', 'a?+a'), regexp_substr('a', 'a?+a'), regexp_extract_all('a', 'a?+a', 0);

SELECT regexp_extract('abcd', '(a|ab)(c|bcd)(d*)', 0), 'abcd' RLIKE '(a|ab)(c|bcd)(d*)', regexp_replace('abcd', '(a|ab)(c|bcd)(d*)', '#'), split('abcd', '(a|ab)(c|bcd)(d*)'), regexp_count('abcd', '(a|ab)(c|bcd)(d*)'), regexp_instr('abcd', '(a|ab)(c|bcd)(d*)'), regexp_substr('abcd', '(a|ab)(c|bcd)(d*)'), regexp_extract_all('abcd', '(a|ab)(c|bcd)(d*)', 0);

SELECT regexp_extract('a \tb', '\\h+', 0), 'a \tb' RLIKE '\\h+', regexp_replace('a \tb', '\\h+', '#'), split('a \tb', '\\h+'), regexp_count('a \tb', '\\h+'), regexp_instr('a \tb', '\\h+'), regexp_substr('a \tb', '\\h+'), regexp_extract_all('a \tb', '\\h+', 0);

SELECT regexp_extract('a\u000d\nb', '\\R', 0), 'a\u000d\nb' RLIKE '\\R', regexp_replace('a\u000d\nb', '\\R', '#'), split('a\u000d\nb', '\\R'), regexp_count('a\u000d\nb', '\\R'), regexp_instr('a\u000d\nb', '\\R'), regexp_substr('a\u000d\nb', '\\R'), regexp_extract_all('a\u000d\nb', '\\R', 0);

SELECT regexp_extract('A', '\\u0041', 0), 'A' RLIKE '\\u0041', regexp_replace('A', '\\u0041', '#'), split('A', '\\u0041'), regexp_count('A', '\\u0041'), regexp_instr('A', '\\u0041'), regexp_substr('A', '\\u0041'), regexp_extract_all('A', '\\u0041', 0);

SELECT regexp_extract('A', '\\x41', 0), 'A' RLIKE '\\x41', regexp_replace('A', '\\x41', '#'), split('A', '\\x41'), regexp_count('A', '\\x41'), regexp_instr('A', '\\x41'), regexp_substr('A', '\\x41'), regexp_extract_all('A', '\\x41', 0);

SELECT regexp_extract('A', '\\x{41}', 0), 'A' RLIKE '\\x{41}', regexp_replace('A', '\\x{41}', '#'), split('A', '\\x{41}'), regexp_count('A', '\\x{41}'), regexp_instr('A', '\\x{41}'), regexp_substr('A', '\\x{41}'), regexp_extract_all('A', '\\x{41}', 0);

SELECT regexp_extract('ab1', '\\p{Alpha}+', 0), 'ab1' RLIKE '\\p{Alpha}+', regexp_replace('ab1', '\\p{Alpha}+', '#'), split('ab1', '\\p{Alpha}+'), regexp_count('ab1', '\\p{Alpha}+'), regexp_instr('ab1', '\\p{Alpha}+'), regexp_substr('ab1', '\\p{Alpha}+'), regexp_extract_all('ab1', '\\p{Alpha}+', 0);

SELECT regexp_extract('aé1', '\\p{L}+', 0), 'aé1' RLIKE '\\p{L}+', regexp_replace('aé1', '\\p{L}+', '#'), split('aé1', '\\p{L}+'), regexp_count('aé1', '\\p{L}+'), regexp_instr('aé1', '\\p{L}+'), regexp_substr('aé1', '\\p{L}+'), regexp_extract_all('aé1', '\\p{L}+', 0);

SELECT regexp_extract('aé1', '\\p{IsAlphabetic}+', 0), 'aé1' RLIKE '\\p{IsAlphabetic}+', regexp_replace('aé1', '\\p{IsAlphabetic}+', '#'), split('aé1', '\\p{IsAlphabetic}+'), regexp_count('aé1', '\\p{IsAlphabetic}+'), regexp_instr('aé1', '\\p{IsAlphabetic}+'), regexp_substr('aé1', '\\p{IsAlphabetic}+'), regexp_extract_all('aé1', '\\p{IsAlphabetic}+', 0);

SELECT regexp_extract('aé1', '\\p{javaLowerCase}+', 0), 'aé1' RLIKE '\\p{javaLowerCase}+', regexp_replace('aé1', '\\p{javaLowerCase}+', '#'), split('aé1', '\\p{javaLowerCase}+'), regexp_count('aé1', '\\p{javaLowerCase}+'), regexp_instr('aé1', '\\p{javaLowerCase}+'), regexp_substr('aé1', '\\p{javaLowerCase}+'), regexp_extract_all('aé1', '\\p{javaLowerCase}+', 0);

SELECT regexp_extract('aÉ', '\\p{Lu}', 0), 'aÉ' RLIKE '\\p{Lu}', regexp_replace('aÉ', '\\p{Lu}', '#'), split('aÉ', '\\p{Lu}'), regexp_count('aÉ', '\\p{Lu}'), regexp_instr('aÉ', '\\p{Lu}'), regexp_substr('aÉ', '\\p{Lu}'), regexp_extract_all('aÉ', '\\p{Lu}', 0);

SELECT regexp_extract('αβ', '\\p{InGreek}+', 0), 'αβ' RLIKE '\\p{InGreek}+', regexp_replace('αβ', '\\p{InGreek}+', '#'), split('αβ', '\\p{InGreek}+'), regexp_count('αβ', '\\p{InGreek}+'), regexp_instr('αβ', '\\p{InGreek}+'), regexp_substr('αβ', '\\p{InGreek}+'), regexp_extract_all('αβ', '\\p{InGreek}+', 0);

SELECT regexp_extract('ab', '\\p{IsLatin}+', 0), 'ab' RLIKE '\\p{IsLatin}+', regexp_replace('ab', '\\p{IsLatin}+', '#'), split('ab', '\\p{IsLatin}+'), regexp_count('ab', '\\p{IsLatin}+'), regexp_instr('ab', '\\p{IsLatin}+'), regexp_substr('ab', '\\p{IsLatin}+'), regexp_extract_all('ab', '\\p{IsLatin}+', 0);

SELECT regexp_extract('a!?', '\\p{Punct}+', 0), 'a!?' RLIKE '\\p{Punct}+', regexp_replace('a!?', '\\p{Punct}+', '#'), split('a!?', '\\p{Punct}+'), regexp_count('a!?', '\\p{Punct}+'), regexp_instr('a!?', '\\p{Punct}+'), regexp_substr('a!?', '\\p{Punct}+'), regexp_extract_all('a!?', '\\p{Punct}+', 0);

SELECT regexp_extract('é', '(?i)É', 0), 'é' RLIKE '(?i)É', regexp_replace('é', '(?i)É', '#'), split('é', '(?i)É'), regexp_count('é', '(?i)É'), regexp_instr('é', '(?i)É'), regexp_substr('é', '(?i)É'), regexp_extract_all('é', '(?i)É', 0);

SELECT regexp_extract('K', '(?i)k', 0), 'K' RLIKE '(?i)k', regexp_replace('K', '(?i)k', '#'), split('K', '(?i)k'), regexp_count('K', '(?i)k'), regexp_instr('K', '(?i)k'), regexp_substr('K', '(?i)k'), regexp_extract_all('K', '(?i)k', 0);

SELECT regexp_extract('É', '(?iu)é', 0), 'É' RLIKE '(?iu)é', regexp_replace('É', '(?iu)é', '#'), split('É', '(?iu)é'), regexp_count('É', '(?iu)é'), regexp_instr('É', '(?iu)é'), regexp_substr('É', '(?iu)é'), regexp_extract_all('É', '(?iu)é', 0);

SELECT regexp_extract('ABCK', '(?i)[a-z]+', 0), 'ABCK' RLIKE '(?i)[a-z]+', regexp_replace('ABCK', '(?i)[a-z]+', '#'), split('ABCK', '(?i)[a-z]+'), regexp_count('ABCK', '(?i)[a-z]+'), regexp_instr('ABCK', '(?i)[a-z]+'), regexp_substr('ABCK', '(?i)[a-z]+'), regexp_extract_all('ABCK', '(?i)[a-z]+', 0);

SELECT regexp_extract('ab', '(?x) a b # c', 0), 'ab' RLIKE '(?x) a b # c', regexp_replace('ab', '(?x) a b # c', '#'), split('ab', '(?x) a b # c'), regexp_count('ab', '(?x) a b # c'), regexp_instr('ab', '(?x) a b # c'), regexp_substr('ab', '(?x) a b # c'), regexp_extract_all('ab', '(?x) a b # c', 0);

SELECT regexp_extract('१२', '\\d+', 0), '१२' RLIKE '\\d+', regexp_replace('१२', '\\d+', '#'), split('१२', '\\d+'), regexp_count('१२', '\\d+'), regexp_instr('१२', '\\d+'), regexp_substr('१२', '\\d+'), regexp_extract_all('१२', '\\d+', 0);

SELECT regexp_extract('é', '(?U)\\w+', 0), 'é' RLIKE '(?U)\\w+', regexp_replace('é', '(?U)\\w+', '#'), split('é', '(?U)\\w+'), regexp_count('é', '(?U)\\w+'), regexp_instr('é', '(?U)\\w+'), regexp_substr('é', '(?U)\\w+'), regexp_extract_all('é', '(?U)\\w+', 0);

SELECT regexp_extract('é', '\\w+', 0), 'é' RLIKE '\\w+', regexp_replace('é', '\\w+', '#'), split('é', '\\w+'), regexp_count('é', '\\w+'), regexp_instr('é', '\\w+'), regexp_substr('é', '\\w+'), regexp_extract_all('é', '\\w+', 0);

SELECT regexp_extract('éfoo', '\\bfoo\\b', 0), 'éfoo' RLIKE '\\bfoo\\b', regexp_replace('éfoo', '\\bfoo\\b', '#'), split('éfoo', '\\bfoo\\b'), regexp_count('éfoo', '\\bfoo\\b'), regexp_instr('éfoo', '\\bfoo\\b'), regexp_substr('éfoo', '\\bfoo\\b'), regexp_extract_all('éfoo', '\\bfoo\\b', 0);

SELECT regexp_extract('é', '\\bé', 0), 'é' RLIKE '\\bé', regexp_replace('é', '\\bé', '#'), split('é', '\\bé'), regexp_count('é', '\\bé'), regexp_instr('é', '\\bé'), regexp_substr('é', '\\bé'), regexp_extract_all('é', '\\bé', 0);

SELECT regexp_extract('aé', '\\Bé', 0), 'aé' RLIKE '\\Bé', regexp_replace('aé', '\\Bé', '#'), split('aé', '\\Bé'), regexp_count('aé', '\\Bé'), regexp_instr('aé', '\\Bé'), regexp_substr('aé', '\\Bé'), regexp_extract_all('aé', '\\Bé', 0);

SELECT regexp_extract('b', '(a)?b\\1', 0), 'b' RLIKE '(a)?b\\1', regexp_replace('b', '(a)?b\\1', '#'), split('b', '(a)?b\\1'), regexp_count('b', '(a)?b\\1'), regexp_instr('b', '(a)?b\\1'), regexp_substr('b', '(a)?b\\1'), regexp_extract_all('b', '(a)?b\\1', 0);

SELECT regexp_extract('aa', '(a*)*', 0), 'aa' RLIKE '(a*)*', regexp_replace('aa', '(a*)*', '#'), split('aa', '(a*)*'), regexp_count('aa', '(a*)*'), regexp_instr('aa', '(a*)*'), regexp_substr('aa', '(a*)*'), regexp_extract_all('aa', '(a*)*', 0);

SELECT regexp_extract('b', '(a*)+', 0), 'b' RLIKE '(a*)+', regexp_replace('b', '(a*)+', '#'), split('b', '(a*)+'), regexp_count('b', '(a*)+'), regexp_instr('b', '(a*)+'), regexp_substr('b', '(a*)+'), regexp_extract_all('b', '(a*)+', 0);

SELECT regexp_extract('abc', '(a|b)*?c', 0), 'abc' RLIKE '(a|b)*?c', regexp_replace('abc', '(a|b)*?c', '#'), split('abc', '(a|b)*?c'), regexp_count('abc', '(a|b)*?c'), regexp_instr('abc', '(a|b)*?c'), regexp_substr('abc', '(a|b)*?c'), regexp_extract_all('abc', '(a|b)*?c', 0);

SELECT regexp_extract('ab', '(?:(a)|b)*', 0), 'ab' RLIKE '(?:(a)|b)*', regexp_replace('ab', '(?:(a)|b)*', '#'), split('ab', '(?:(a)|b)*'), regexp_count('ab', '(?:(a)|b)*'), regexp_instr('ab', '(?:(a)|b)*'), regexp_substr('ab', '(?:(a)|b)*'), regexp_extract_all('ab', '(?:(a)|b)*', 0);

SELECT regexp_extract('ab', '(?:(a)|(b))*', 0), 'ab' RLIKE '(?:(a)|(b))*', regexp_replace('ab', '(?:(a)|(b))*', '#'), split('ab', '(?:(a)|(b))*'), regexp_count('ab', '(?:(a)|(b))*'), regexp_instr('ab', '(?:(a)|(b))*'), regexp_substr('ab', '(?:(a)|(b))*'), regexp_extract_all('ab', '(?:(a)|(b))*', 0);

SELECT regexp_extract('aab', '(a*?)*b', 0), 'aab' RLIKE '(a*?)*b', regexp_replace('aab', '(a*?)*b', '#'), split('aab', '(a*?)*b'), regexp_count('aab', '(a*?)*b'), regexp_instr('aab', '(a*?)*b'), regexp_substr('aab', '(a*?)*b'), regexp_extract_all('aab', '(a*?)*b', 0);

SELECT regexp_extract('a.bbb', '\\Qa.b\\E+', 0), 'a.bbb' RLIKE '\\Qa.b\\E+', regexp_replace('a.bbb', '\\Qa.b\\E+', '#'), split('a.bbb', '\\Qa.b\\E+'), regexp_count('a.bbb', '\\Qa.b\\E+'), regexp_instr('a.bbb', '\\Qa.b\\E+'), regexp_substr('a.bbb', '\\Qa.b\\E+'), regexp_extract_all('a.bbb', '\\Qa.b\\E+', 0);

SELECT regexp_extract('a', '\\Qa', 0), 'a' RLIKE '\\Qa', regexp_replace('a', '\\Qa', '#'), split('a', '\\Qa'), regexp_count('a', '\\Qa'), regexp_instr('a', '\\Qa'), regexp_substr('a', '\\Qa'), regexp_extract_all('a', '\\Qa', 0);

SELECT regexp_extract('aa', 'a{2}', 0), 'aa' RLIKE 'a{2}', regexp_replace('aa', 'a{2}', '#'), split('aa', 'a{2}'), regexp_count('aa', 'a{2}'), regexp_instr('aa', 'a{2}'), regexp_substr('aa', 'a{2}'), regexp_extract_all('aa', 'a{2}', 0);

SELECT regexp_extract('a', 'a{1001}', 0), 'a' RLIKE 'a{1001}', regexp_replace('a', 'a{1001}', '#'), split('a', 'a{1001}'), regexp_count('a', 'a{1001}'), regexp_instr('a', 'a{1001}'), regexp_substr('a', 'a{1001}'), regexp_extract_all('a', 'a{1001}', 0);

SELECT regexp_extract('😀x', 'x*', 0), '😀x' RLIKE 'x*', regexp_replace('😀x', 'x*', '#'), split('😀x', 'x*'), regexp_count('😀x', 'x*'), regexp_instr('😀x', 'x*'), regexp_substr('😀x', 'x*'), regexp_extract_all('😀x', 'x*', 0);

SELECT regexp_extract('😀', '.', 0), '😀' RLIKE '.', regexp_replace('😀', '.', '#'), split('😀', '.'), regexp_count('😀', '.'), regexp_instr('😀', '.'), regexp_substr('😀', '.'), regexp_extract_all('😀', '.', 0);

SELECT regexp_extract('\u001b', '\\e', 0), '\u001b' RLIKE '\\e', regexp_replace('\u001b', '\\e', '#'), split('\u001b', '\\e'), regexp_count('\u001b', '\\e'), regexp_instr('\u001b', '\\e'), regexp_substr('\u001b', '\\e'), regexp_extract_all('\u001b', '\\e', 0);

SELECT regexp_extract('\u0001', '\\cA', 0), '\u0001' RLIKE '\\cA', regexp_replace('\u0001', '\\cA', '#'), split('\u0001', '\\cA'), regexp_count('\u0001', '\\cA'), regexp_instr('\u0001', '\\cA'), regexp_substr('\u0001', '\\cA'), regexp_extract_all('\u0001', '\\cA', 0);

SELECT regexp_extract('A', '\\0101', 0), 'A' RLIKE '\\0101', regexp_replace('A', '\\0101', '#'), split('A', '\\0101'), regexp_count('A', '\\0101'), regexp_instr('A', '\\0101'), regexp_substr('A', '\\0101'), regexp_extract_all('A', '\\0101', 0);

SELECT regexp_extract('\u0007', '\\07', 0), '\u0007' RLIKE '\\07', regexp_replace('\u0007', '\\07', '#'), split('\u0007', '\\07'), regexp_count('\u0007', '\\07'), regexp_instr('\u0007', '\\07'), regexp_substr('\u0007', '\\07'), regexp_extract_all('\u0007', '\\07', 0);

SELECT regexp_extract('\n', '\\v', 0), '\n' RLIKE '\\v', regexp_replace('\n', '\\v', '#'), split('\n', '\\v'), regexp_count('\n', '\\v'), regexp_instr('\n', '\\v'), regexp_substr('\n', '\\v'), regexp_extract_all('\n', '\\v', 0);

SELECT regexp_extract('\u000b', '\\s', 0), '\u000b' RLIKE '\\s', regexp_replace('\u000b', '\\s', '#'), split('\u000b', '\\s'), regexp_count('\u000b', '\\s'), regexp_instr('\u000b', '\\s'), regexp_substr('\u000b', '\\s'), regexp_extract_all('\u000b', '\\s', 0);

SELECT regexp_extract('\u00a0', '\\s', 0), '\u00a0' RLIKE '\\s', regexp_replace('\u00a0', '\\s', '#'), split('\u00a0', '\\s'), regexp_count('\u00a0', '\\s'), regexp_instr('\u00a0', '\\s'), regexp_substr('\u00a0', '\\s'), regexp_extract_all('\u00a0', '\\s', 0);

SELECT regexp_extract('\u000b a', '\\S+', 0), '\u000b a' RLIKE '\\S+', regexp_replace('\u000b a', '\\S+', '#'), split('\u000b a', '\\S+'), regexp_count('\u000b a', '\\S+'), regexp_instr('\u000b a', '\\S+'), regexp_substr('\u000b a', '\\S+'), regexp_extract_all('\u000b a', '\\S+', 0);

SELECT regexp_extract('12a3', '\\G\\d', 0), '12a3' RLIKE '\\G\\d', regexp_replace('12a3', '\\G\\d', '#'), split('12a3', '\\G\\d'), regexp_count('12a3', '\\G\\d'), regexp_instr('12a3', '\\G\\d'), regexp_substr('12a3', '\\G\\d'), regexp_extract_all('12a3', '\\G\\d', 0);

SELECT regexp_extract('a]', '[]a]', 0), 'a]' RLIKE '[]a]', regexp_replace('a]', '[]a]', '#'), split('a]', '[]a]'), regexp_count('a]', '[]a]'), regexp_instr('a]', '[]a]'), regexp_substr('a]', '[]a]'), regexp_extract_all('a]', '[]a]', 0);

SELECT regexp_extract('b', '[^]a]', 0), 'b' RLIKE '[^]a]', regexp_replace('b', '[^]a]', '#'), split('b', '[^]a]'), regexp_count('b', '[^]a]'), regexp_instr('b', '[^]a]'), regexp_substr('b', '[^]a]'), regexp_extract_all('b', '[^]a]', 0);

SELECT regexp_extract('-', '[a-]', 0), '-' RLIKE '[a-]', regexp_replace('-', '[a-]', '#'), split('-', '[a-]'), regexp_count('-', '[a-]'), regexp_instr('-', '[a-]'), regexp_substr('-', '[a-]'), regexp_extract_all('-', '[a-]', 0);

SELECT regexp_extract('a-b', '[\\w-]+', 0), 'a-b' RLIKE '[\\w-]+', regexp_replace('a-b', '[\\w-]+', '#'), split('a-b', '[\\w-]+'), regexp_count('a-b', '[\\w-]+'), regexp_instr('a-b', '[\\w-]+'), regexp_substr('a-b', '[\\w-]+'), regexp_extract_all('a-b', '[\\w-]+', 0);

SELECT regexp_extract('_', '\\_', 0), '_' RLIKE '\\_', regexp_replace('_', '\\_', '#'), split('_', '\\_'), regexp_count('_', '\\_'), regexp_instr('_', '\\_'), regexp_substr('_', '\\_'), regexp_extract_all('_', '\\_', 0);

SELECT regexp_extract('a/b', 'a\\/b', 0), 'a/b' RLIKE 'a\\/b', regexp_replace('a/b', 'a\\/b', '#'), split('a/b', 'a\\/b'), regexp_count('a/b', 'a\\/b'), regexp_instr('a/b', 'a\\/b'), regexp_substr('a/b', 'a\\/b'), regexp_extract_all('a/b', 'a\\/b', 0);

SELECT regexp_extract('aa', '(?<n>a)\\k<n>', 0), 'aa' RLIKE '(?<n>a)\\k<n>', regexp_replace('aa', '(?<n>a)\\k<n>', '#'), split('aa', '(?<n>a)\\k<n>'), regexp_count('aa', '(?<n>a)\\k<n>'), regexp_instr('aa', '(?<n>a)\\k<n>'), regexp_substr('aa', '(?<n>a)\\k<n>'), regexp_extract_all('aa', '(?<n>a)\\k<n>', 0);

SELECT regexp_extract('abc', '(?>a|ab)c', 0), 'abc' RLIKE '(?>a|ab)c', regexp_replace('abc', '(?>a|ab)c', '#'), split('abc', '(?>a|ab)c'), regexp_count('abc', '(?>a|ab)c'), regexp_instr('abc', '(?>a|ab)c'), regexp_substr('abc', '(?>a|ab)c'), regexp_extract_all('abc', '(?>a|ab)c', 0);

SELECT regexp_extract('ab:', '[[:alpha:]]+', 0), 'ab:' RLIKE '[[:alpha:]]+', regexp_replace('ab:', '[[:alpha:]]+', '#'), split('ab:', '[[:alpha:]]+'), regexp_count('ab:', '[[:alpha:]]+'), regexp_instr('ab:', '[[:alpha:]]+'), regexp_substr('ab:', '[[:alpha:]]+'), regexp_extract_all('ab:', '[[:alpha:]]+', 0);

SELECT regexp_extract('a', '^*', 0), 'a' RLIKE '^*', regexp_replace('a', '^*', '#'), split('a', '^*'), regexp_count('a', '^*'), regexp_instr('a', '^*'), regexp_substr('a', '^*'), regexp_extract_all('a', '^*', 0);

SELECT regexp_extract('e\u0301', '\\X', 0), 'e\u0301' RLIKE '\\X', regexp_replace('e\u0301', '\\X', '#'), split('e\u0301', '\\X'), regexp_count('e\u0301', '\\X'), regexp_instr('e\u0301', '\\X'), regexp_substr('e\u0301', '\\X'), regexp_extract_all('e\u0301', '\\X', 0);

SELECT regexp_extract('aé', '\\pL+', 0), 'aé' RLIKE '\\pL+', regexp_replace('aé', '\\pL+', '#'), split('aé', '\\pL+'), regexp_count('aé', '\\pL+'), regexp_instr('aé', '\\pL+'), regexp_substr('aé', '\\pL+'), regexp_extract_all('aé', '\\pL+', 0);

SELECT regexp_extract('1', '\\PL', 0), '1' RLIKE '\\PL', regexp_replace('1', '\\PL', '#'), split('1', '\\PL'), regexp_count('1', '\\PL'), regexp_instr('1', '\\PL'), regexp_substr('1', '\\PL'), regexp_extract_all('1', '\\PL', 0);

SELECT regexp_extract('\n', '(?-s).', 0), '\n' RLIKE '(?-s).', regexp_replace('\n', '(?-s).', '#'), split('\n', '(?-s).'), regexp_count('\n', '(?-s).'), regexp_instr('\n', '(?-s).'), regexp_substr('\n', '(?-s).'), regexp_extract_all('\n', '(?-s).', 0);

SELECT regexp_extract('ab', '(?i:A)b', 0), 'ab' RLIKE '(?i:A)b', regexp_replace('ab', '(?i:A)b', '#'), split('ab', '(?i:A)b'), regexp_count('ab', '(?i:A)b'), regexp_instr('ab', '(?i:A)b'), regexp_substr('ab', '(?i:A)b'), regexp_extract_all('ab', '(?i:A)b', 0);

SELECT regexp_extract('ab', '\\Aab', 0), 'ab' RLIKE '\\Aab', regexp_replace('ab', '\\Aab', '#'), split('ab', '\\Aab'), regexp_count('ab', '\\Aab'), regexp_instr('ab', '\\Aab'), regexp_substr('ab', '\\Aab'), regexp_extract_all('ab', '\\Aab', 0);

SELECT regexp_extract('b', 'a|', 0), 'b' RLIKE 'a|', regexp_replace('b', 'a|', '#'), split('b', 'a|'), regexp_count('b', 'a|'), regexp_instr('b', 'a|'), regexp_substr('b', 'a|'), regexp_extract_all('b', 'a|', 0);

SELECT regexp_extract('a', '|a', 0), 'a' RLIKE '|a', regexp_replace('a', '|a', '#'), split('a', '|a'), regexp_count('a', '|a'), regexp_instr('a', '|a'), regexp_substr('a', '|a'), regexp_extract_all('a', '|a', 0);

SELECT regexp_extract('ab', '()', 0), 'ab' RLIKE '()', regexp_replace('ab', '()', '#'), split('ab', '()'), regexp_count('ab', '()'), regexp_instr('ab', '()'), regexp_substr('ab', '()'), regexp_extract_all('ab', '()', 0);

SELECT regexp_extract('a\u000db\u000d', '(?d)a.b$', 0), 'a\u000db\u000d' RLIKE '(?d)a.b$', regexp_replace('a\u000db\u000d', '(?d)a.b$', '#'), split('a\u000db\u000d', '(?d)a.b$'), regexp_count('a\u000db\u000d', '(?d)a.b$'), regexp_instr('a\u000db\u000d', '(?d)a.b$'), regexp_substr('a\u000db\u000d', '(?d)a.b$'), regexp_extract_all('a\u000db\u000d', '(?d)a.b$', 0);

SELECT regexp_extract('abc', '\\w{2,}?', 0), 'abc' RLIKE '\\w{2,}?', regexp_replace('abc', '\\w{2,}?', '#'), split('abc', '\\w{2,}?'), regexp_count('abc', '\\w{2,}?'), regexp_instr('abc', '\\w{2,}?'), regexp_substr('abc', '\\w{2,}?'), regexp_extract_all('abc', '\\w{2,}?', 0);

SELECT regexp_extract('bcd', '(?<=a|bc)d', 0), 'bcd' RLIKE '(?<=a|bc)d', regexp_replace('bcd', '(?<=a|bc)d', '#'), split('bcd', '(?<=a|bc)d'), regexp_count('bcd', '(?<=a|bc)d'), regexp_instr('bcd', '(?<=a|bc)d'), regexp_substr('bcd', '(?<=a|bc)d'), regexp_extract_all('bcd', '(?<=a|bc)d', 0);

SELECT regexp_extract('aab', '(?<=a+)b', 0), 'aab' RLIKE '(?<=a+)b', regexp_replace('aab', '(?<=a+)b', '#'), split('aab', '(?<=a+)b'), regexp_count('aab', '(?<=a+)b'), regexp_instr('aab', '(?<=a+)b'), regexp_substr('aab', '(?<=a+)b'), regexp_extract_all('aab', '(?<=a+)b', 0);

SELECT regexp_extract('aab', '(?<=a{1,3})b', 0), 'aab' RLIKE '(?<=a{1,3})b', regexp_replace('aab', '(?<=a{1,3})b', '#'), split('aab', '(?<=a{1,3})b'), regexp_count('aab', '(?<=a{1,3})b'), regexp_instr('aab', '(?<=a{1,3})b'), regexp_substr('aab', '(?<=a{1,3})b'), regexp_extract_all('aab', '(?<=a{1,3})b', 0);

SELECT regexp_extract('baaabac', '(?=(a+))a*b\\1', 0), 'baaabac' RLIKE '(?=(a+))a*b\\1', regexp_replace('baaabac', '(?=(a+))a*b\\1', '#'), split('baaabac', '(?=(a+))a*b\\1'), regexp_count('baaabac', '(?=(a+))a*b\\1'), regexp_instr('baaabac', '(?=(a+))a*b\\1'), regexp_substr('baaabac', '(?=(a+))a*b\\1'), regexp_extract_all('baaabac', '(?=(a+))a*b\\1', 0);

SELECT regexp_extract('a', '\\1(a)', 0), 'a' RLIKE '\\1(a)', regexp_replace('a', '\\1(a)', '#'), split('a', '\\1(a)'), regexp_count('a', '\\1(a)'), regexp_instr('a', '\\1(a)'), regexp_substr('a', '\\1(a)'), regexp_extract_all('a', '\\1(a)', 0);

SELECT regexp_extract('aa', '(a)\\2', 0), 'aa' RLIKE '(a)\\2', regexp_replace('aa', '(a)\\2', '#'), split('aa', '(a)\\2'), regexp_count('aa', '(a)\\2'), regexp_instr('aa', '(a)\\2'), regexp_substr('aa', '(a)\\2'), regexp_extract_all('aa', '(a)\\2', 0);

SELECT regexp_extract('aa1', '(a)\\11', 0), 'aa1' RLIKE '(a)\\11', regexp_replace('aa1', '(a)\\11', '#'), split('aa1', '(a)\\11'), regexp_count('aa1', '(a)\\11'), regexp_instr('aa1', '(a)\\11'), regexp_substr('aa1', '(a)\\11'), regexp_extract_all('aa1', '(a)\\11', 0);

SELECT regexp_extract('a]', ']', 0), 'a]' RLIKE ']', regexp_replace('a]', ']', '#'), split('a]', ']'), regexp_count('a]', ']'), regexp_instr('a]', ']'), regexp_substr('a]', ']'), regexp_extract_all('a]', ']', 0);

SELECT regexp_extract('}', '}', 0), '}' RLIKE '}', regexp_replace('}', '}', '#'), split('}', '}'), regexp_count('}', '}'), regexp_instr('}', '}'), regexp_substr('}', '}'), regexp_extract_all('}', '}', 0);

SELECT regexp_extract('\n', '[^\\n]', 0), '\n' RLIKE '[^\\n]', regexp_replace('\n', '[^\\n]', '#'), split('\n', '[^\\n]'), regexp_count('\n', '[^\\n]'), regexp_instr('\n', '[^\\n]'), regexp_substr('\n', '[^\\n]'), regexp_extract_all('\n', '[^\\n]', 0);

SELECT regexp_extract('ab', '[\\p{L}&&[^a]]', 0), 'ab' RLIKE '[\\p{L}&&[^a]]', regexp_replace('ab', '[\\p{L}&&[^a]]', '#'), split('ab', '[\\p{L}&&[^a]]'), regexp_count('ab', '[\\p{L}&&[^a]]'), regexp_instr('ab', '[\\p{L}&&[^a]]'), regexp_substr('ab', '[\\p{L}&&[^a]]'), regexp_extract_all('ab', '[\\p{L}&&[^a]]', 0);

SELECT regexp_extract('ab', '[^a&&b]', 0), 'ab' RLIKE '[^a&&b]', regexp_replace('ab', '[^a&&b]', '#'), split('ab', '[^a&&b]'), regexp_count('ab', '[^a&&b]'), regexp_instr('ab', '[^a&&b]'), regexp_substr('ab', '[^a&&b]'), regexp_extract_all('ab', '[^a&&b]', 0);

SELECT s, regexp_extract(s, p, 1), s RLIKE p FROM VALUES ('foobar', '(?<=foo)(bar)'), ('a1b2', '(?<=[a-z])(\\d)'), ('ab', NULL), (NULL, '(') AS t(s, p);

SELECT regexp_replace('a1b2', '(?<=[a-z])\\d', '#'), regexp_replace('a1b2', '(?<l>[a-z])(?<d>\\d)', '${d}${l}');

SELECT regexp_replace(s, '\\s+$', '') FROM VALUES ('a  \n'), ('b\t'), ('c') AS t(s);

SELECT count(*) FROM VALUES ('x\n'), ('x'), ('y') AS t(s) WHERE s RLIKE '^x$';

SELECT split(s, '(?<=,)') FROM VALUES ('a,b,,c'), (''), (NULL) AS t(s);

SELECT split('aXbXc', '(?=X)', 2), split('😀a', ''), split('😀a', 'x*'), split('a😀', '(?!z)');

SELECT regexp_instr('😀ab', 'b'), regexp_instr('é😀b', 'b$'), regexp_count('😀', '(a|b)*');

SELECT parse_url('http://h/p?a=1&bb=2', 'QUERY', '(?<=b)b'), parse_url('http://h/p?a=1&bb=2', 'QUERY', 'b+');

SELECT regexp_extract('abaab', '(?:(a)*b)+', 1), regexp_extract('abcd', '(\\w(\\w))*cd', 2), regexp_extract('ab', '(?:(a)|b)*', 1);

SELECT regexp_extract('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', '(a*)*b', 0);

SELECT length(regexp_replace(repeat('ab', 200), '(?:a(?=b)|b)*', '')), regexp_count(repeat('a1', 5000), '(?<=a)1');

SELECT regexp_replace('a1', '(?<l>a)', '${x}');

SELECT regexp_extract('ab', '(?<=a+)b', 0), regexp_extract('ab', '(?<=(?:a|b){1,2})b', 0);

SELECT * FROM VALUES ('a\r'), ('ab') AS t(s) WHERE s LIKE 'a_' AND s RLIKE 'a.';

SELECT transform(array('a1', 'b'), x -> regexp_replace(x, '(?<=[a-z])\\d$', '!'));

SELECT regexp_extract(s, '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )', 0), regexp_instr(s, '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )'), split(s, '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )', 2), regexp_count(s, '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )') FROM VALUES (0, ']bba\n1', '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )'), (1, 'aka', '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )'), (2, 'b1a&', '(?<=(aa++a*?^|1?k)*ba{2}|(?=1*+a{2,}?k)\\1{1,}|\\1\\1*)|(a|b{1,2}(?i: {1,2}?b)? )') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)'), regexp_extract_all(s, '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)', 0), regexp_replace(s, '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)', '#'), split(s, '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)') FROM VALUES (0, 'ſké1k', '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)'), (1, 'akak^b', '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)'), (2, 'kbkÉ1]', '(?=|\\W{0}){1,2}?(?=\\p{Lu}a?+)||(?:(?>)\\p{Punct}b)(é{1,}(aa{0,2})(?=b)|(a\\p{Alpha}|a|ba{0}){0,2}|([^a[^1]K]{1,2}?k{2}|a*+)1\\3+)') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*', regexp_extract(s, '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*', 0), split(s, '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*', 2), regexp_instr(s, '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*') FROM VALUES (0, '\n\na1\n', '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*'), (1, '1\na1aa1\n', '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*'), (2, 'a]1kKa_a', '\\p{L}{1,}|()(1{0,2}éa(aa|)+?){2,}?| *+k*') AS t(i, s, p) ORDER BY i;

SELECT split(s, '\\1*?b', 2), regexp_extract(s, '\\1*?b', 0), regexp_replace(s, '\\1*?b', '#'), regexp_extract_all(s, '\\1*?b', 0) FROM VALUES (0, '\na1', '\\1*?b'), (1, 'aa\naK\n-', '\\1*?b'), (2, 'a-b', '\\1*?b') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '[0-9K-]b\\H*|kb\\H'), split(s, '[0-9K-]b\\H*|kb\\H', 2), regexp_extract(s, '[0-9K-]b\\H*|kb\\H', 0), regexp_replace(s, '[0-9K-]b\\H*|kb\\H', '<$0>') FROM VALUES (0, 'aa101aa\n', '[0-9K-]b\\H*|kb\\H'), (1, 'a1_-1\u0301\n&', '[0-9K-]b\\H*|kb\\H'), (2, 'bka1b k', '[0-9K-]b\\H*|kb\\H') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)', 0), regexp_replace(s, 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)', '<$0>'), regexp_extract_all(s, 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)', 0), regexp_substr(s, 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)') FROM VALUES (0, 'aa1', 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)'), (1, 'b\naKa', 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)'), (2, 'kk', 'é+?[^\\]-]??|b+b+\\3(b|a|1\\3{1,2}?b)') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, 'a(?i:\\3)ba', 0), regexp_replace(s, 'a(?i:\\3)ba', '<$0>'), split(s, 'a(?i:\\3)ba'), regexp_extract(s, 'a(?i:\\3)ba', 0) FROM VALUES (0, '111a', 'a(?i:\\3)ba'), (1, 'b', 'a(?i:\\3)ba'), (2, 'aaabbſ_1', 'a(?i:\\3)ba') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '(?>)| {1,}|(a\\2?+)a{0,2}\\X?'), regexp_count(s, '(?>)| {1,}|(a\\2?+)a{0,2}\\X?'), regexp_substr(s, '(?>)| {1,}|(a\\2?+)a{0,2}\\X?'), regexp_extract(s, '(?>)| {1,}|(a\\2?+)a{0,2}\\X?', 0) FROM VALUES (0, 'b', '(?>)| {1,}|(a\\2?+)a{0,2}\\X?'), (1, '1kK', '(?>)| {1,}|(a\\2?+)a{0,2}\\X?'), (2, ' a-\nbaa', '(?>)| {1,}|(a\\2?+)a{0,2}\\X?') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?'), regexp_extract(s, '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?', 0), regexp_replace(s, '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?', '#'), regexp_count(s, '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?') FROM VALUES (0, 'a ] ', '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?'), (1, '1k a-a', '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?'), (2, '^\u000dk\n1k\n', '\\p{L}+|[^[^0-9[_]]é]{2} {1,2}b[é-ü]+?') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?'), regexp_count(s, '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?'), split(s, '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?', 2), regexp_extract_all(s, '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?', 0) FROM VALUES (0, 'ak\naa\u0085😀\n', '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?'), (1, 'ſa', '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?'), (2, 'ba', '|()*+[aéb](?>(?<= *? |) (?= |b{1,})()|b[\\nk0-9]{0,2}b*a|\\A*?[kK&&[^0-9&&[1]]]{2,}?)*?') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), regexp_replace(s, p, '#'), regexp_count(s, p), regexp_instr(s, p) FROM VALUES (0, 'aaa', 'b(?<=a)(b){0}|b*?|\\Db*+'), (1, '😀', 'b(?<=a)(b){0}|b*?|\\Db*+'), (2, 'a 😀K\n\na', 'b(?<=a)(b){0}|b*?|\\Db*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, '^{0}(?:ab|)1+?\\R*?|é?+1a\\X', 0), regexp_extract_all(s, '^{0}(?:ab|)1+?\\R*?|é?+1a\\X', 0), regexp_substr(s, '^{0}(?:ab|)1+?\\R*?|é?+1a\\X'), regexp_count(s, '^{0}(?:ab|)1+?\\R*?|é?+1a\\X') FROM VALUES (0, 'ak1', '^{0}(?:ab|)1+?\\R*?|é?+1a\\X'), (1, '0b K\nb&', '^{0}(?:ab|)1+?\\R*?|é?+1a\\X'), (2, 'ékaaſ k', '^{0}(?:ab|)1+?\\R*?|é?+1a\\X') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?'), s RLIKE 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?', regexp_extract(s, 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?', 0), regexp_replace(s, 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?', '<$0>') FROM VALUES (0, 'b1\n\n\n1', 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?'), (1, 'k1ak', 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?'), (2, 'b', 'é*?((?i:a\\3|k{1,}a{0}b*)|^?)+?') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '[a-c]\\P{L}|\\0141?', '<$0>'), regexp_instr(s, '[a-c]\\P{L}|\\0141?'), s RLIKE '[a-c]\\P{L}|\\0141?', regexp_substr(s, '[a-c]\\P{L}|\\0141?') FROM VALUES (0, ']\n', '[a-c]\\P{L}|\\0141?'), (1, '\na', '[a-c]\\P{L}|\\0141?'), (2, 'bb\u00851ab-', '[a-c]\\P{L}|\\0141?') AS t(i, s, p) ORDER BY i;

SELECT split(s, p, 2), s RLIKE p, regexp_substr(s, p), regexp_count(s, p) FROM VALUES (0, 'akka\nſ', '\\p{IsAlphabetic}b++ '), (1, 'baék&', '\\p{IsAlphabetic}b++ '), (2, 'aa', '\\p{IsAlphabetic}b++ ') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, ' {2,}?|(){1,}(?:|)??b', '#'), regexp_count(s, ' {2,}?|(){1,}(?:|)??b'), regexp_extract_all(s, ' {2,}?|(){1,}(?:|)??b', 0), s RLIKE ' {2,}?|(){1,}(?:|)??b' FROM VALUES (0, 'ÉÉK\nKé1', ' {2,}?|(){1,}(?:|)??b'), (1, '_ſ&kbſ1', ' {2,}?|(){1,}(?:|)??b'), (2, 'K', ' {2,}?|(){1,}(?:|)??b') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), split(s, p), split(s, p, 2), regexp_extract(s, p, 0) FROM VALUES (0, 'b\n', 'a{1,2}? |[\\p{L}]k{2}|\\3\\h??'), (1, '1K\n', 'a{1,2}? |[\\p{L}]k{2}|\\3\\h??'), (2, 'kaaK1k', 'a{1,2}? |[\\p{L}]k{2}|\\3\\h??') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_substr(s, p), regexp_extract(s, p, 0), regexp_extract_all(s, p, 0) FROM VALUES (0, '1', '\\p{L}+?b'), (1, '11kbk', '\\p{L}+?b'), (2, 'kakk1a', '\\p{L}+?b') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, 'a|[é]|', 0), regexp_replace(s, 'a|[é]|', '#'), regexp_count(s, 'a|[é]|'), regexp_extract_all(s, 'a|[é]|', 0) FROM VALUES (0, 'kKK\u0301', 'a|[é]|'), (1, '-1', 'a|[é]|'), (2, 'k', 'a|[é]|') AS t(i, s, p) ORDER BY i;

SELECT split(s, 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)', 2), s RLIKE 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)', regexp_instr(s, 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)'), regexp_replace(s, 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)', '#') FROM VALUES (0, '\na', 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)'), (1, '1\u000d\nk^bk ', 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)'), (2, 'aÉ\u0085b1', 'a\\p{Lower}b{1,2}?(?=(a?\\1*+||a+)?+b\\1{1,2}?a{2}|\\3?(?>[\\W-\\w]??b\\x{1F600}{1,} {0}|)\\2|(?!aa++){1,2}?(1a++| ++){2,}?ba*?)') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?'), regexp_extract(s, '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?', 0), regexp_extract_all(s, '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?', 0), regexp_replace(s, '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?', '#') FROM VALUES (0, 'kakk😀bb', '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?'), (1, '😀a', '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?'), (2, '\nb1', '(é) {1,2}?b|(a*+\\pN*)((?>){1,}b{1,2}?){2,}?') AS t(i, s, p) ORDER BY i;

SELECT split(s, p, 2), regexp_instr(s, p), regexp_extract(s, p, 0), regexp_substr(s, p) FROM VALUES (0, ' \n\nka', '\\p{IsAlphabetic}|'), (1, 'b\u0085', '\\p{IsAlphabetic}|'), (2, 'akkaba', '\\p{IsAlphabetic}|') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_extract_all(s, p, 0), split(s, p, 2), regexp_instr(s, p) FROM VALUES (0, 'a1a^Kbka', 'b|(?<=1{0,2}1++(?<=aa\\Aé{0,2}|)b){1,2}(?:ba(?<=aa){1,2}|k+?|([kA-Z1]a|a++aa))a(?= )*?|(a??|a*+)*?[^&&[ 1]]'), (1, '\nakba1\n', 'b|(?<=1{0,2}1++(?<=aa\\Aé{0,2}|)b){1,2}(?:ba(?<=aa){1,2}|k+?|([kA-Z1]a|a++aa))a(?= )*?|(a??|a*+)*?[^&&[ 1]]'), (2, '11k', 'b|(?<=1{0,2}1++(?<=aa\\Aé{0,2}|)b){1,2}(?:ba(?<=aa){1,2}|k+?|([kA-Z1]a|a++aa))a(?= )*?|(a??|a*+)*?[^&&[ 1]]') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '\\P{L}(?<!)[\\s]\\D', regexp_instr(s, '\\P{L}(?<!)[\\s]\\D'), regexp_substr(s, '\\P{L}(?<!)[\\s]\\D'), regexp_extract_all(s, '\\P{L}(?<!)[\\s]\\D', 0) FROM VALUES (0, 'É', '\\P{L}(?<!)[\\s]\\D'), (1, 'a1kKka', '\\P{L}(?<!)[\\s]\\D'), (2, 'b\u000d^^', '\\P{L}(?<!)[\\s]\\D') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, 'a++ a(b??1*? (?<!é+?){1,}){0}'), regexp_extract(s, 'a++ a(b??1*? (?<!é+?){1,}){0}', 0), regexp_replace(s, 'a++ a(b??1*? (?<!é+?){1,}){0}', '#'), regexp_substr(s, 'a++ a(b??1*? (?<!é+?){1,}){0}') FROM VALUES (0, 'ab1Kaa_', 'a++ a(b??1*? (?<!é+?){1,}){0}'), (1, '\n1b]b1^', 'a++ a(b??1*? (?<!é+?){1,}){0}'), (2, '_1_1\nK\n\n', 'a++ a(b??1*? (?<!é+?){1,}){0}') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), regexp_replace(s, p, '<$0>'), s RLIKE p, regexp_substr(s, p) FROM VALUES (0, 'aÉ\u000dabb&', '(\\3)++\\bb([[^b-z[1\\n]]b-zé-ü]|^+){2}|\\p{Alpha}\\Qa.\\E{2}1+'), (1, '\u000d0k\n 1bk', '(\\3)++\\bb([[^b-z[1\\n]]b-zé-ü]|^+){2}|\\p{Alpha}\\Qa.\\E{2}1+'), (2, '\n', '(\\3)++\\bb([[^b-z[1\\n]]b-zé-ü]|^+){2}|\\p{Alpha}\\Qa.\\E{2}1+') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+', split(s, '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+'), regexp_extract(s, '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+', 0), regexp_instr(s, '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+') FROM VALUES (0, 'kK\nk\n0', '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+'), (1, '0k', '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+'), (2, '1😀a1', '|\\2(?<!1([A-ZéA-Z]++|a{1,2}?){0,2}|a|[b]b)[ ]*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), regexp_replace(s, p, '<$0>'), split(s, p, 2), s RLIKE p FROM VALUES (0, '1é11aé\n', '[\\né-üé]++[\\wA-Z\\p{L}]+'), (1, '\u0301ſ\na\na^', '[\\né-üé]++[\\wA-Z\\p{L}]+'), (2, 'ba^^akb', '[\\né-üé]++[\\wA-Z\\p{L}]+') AS t(i, s, p) ORDER BY i;

SELECT split(s, 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} ', 2), regexp_replace(s, 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} ', '<$0>'), regexp_count(s, 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} '), regexp_extract(s, 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} ', 0) FROM VALUES (0, 'É1\u0085^k\n', 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} '), (1, '1ab', 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} '), (2, '😀a1ak^', 'a(?:[a-céa](?:|\\z+a)$\\x{1F600})é|b*?(?:k){2}()|[^&&[^ ][^K_]]{2} ') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}'), s RLIKE '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}', regexp_count(s, '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}'), regexp_extract_all(s, '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}', 0) FROM VALUES (0, '1k\n&', '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}'), (1, '0\nbaa\nab', '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}'), (2, 'k\naa1a^1', '(?!\\Z\\B(?i:){0}(?:a)?|b){0,2}(?!\\H{1,2}?\\p{Lower}(a{1,2}|é?+))*+b?+(?![K&&[^\\x00-\\x20kb]b-z]{1,2}?\\Z*?b {0,2}|[^\\d]++|\\h +?b){1,}') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '\\p{Lower}'), split(s, '\\p{Lower}'), regexp_replace(s, '\\p{Lower}', '#'), regexp_extract_all(s, '\\p{Lower}', 0) FROM VALUES (0, 'b', '\\p{Lower}'), (1, 'kak😀ſ\n', '\\p{Lower}'), (2, 'É1\u0085aa\n\u00851', '\\p{Lower}') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), regexp_substr(s, p), regexp_replace(s, p, '#'), regexp_extract(s, p, 0) FROM VALUES (0, '\naa0b', 'b[1\\nb-z]b{2,}?|(k++(?:[b-zab-z]\\b|aa+?|a{1,}a*)*?a{0}\\x61*+|ab?+)\\Qa.\\E{2}|$+?'), (1, '\na&k', 'b[1\\nb-z]b{2,}?|(k++(?:[b-zab-z]\\b|aa+?|a{1,}a*)*?a{0}\\x61*+|ab?+)\\Qa.\\E{2}|$+?'), (2, 'kaKakbak', 'b[1\\nb-z]b{2,}?|(k++(?:[b-zab-z]\\b|aa+?|a{1,}a*)*?a{0}\\x61*+|ab?+)\\Qa.\\E{2}|$+?') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)', '#'), regexp_count(s, '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)'), split(s, '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)', 2), split(s, '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)') FROM VALUES (0, '\u03010bbba', '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)'), (1, 'aaa', '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)'), (2, '1ak-aé', '[-é-ü]+(?!é|b{2,}?(?:a)?+b(?:|1a{2})|1{0}(?i:a){0,2}a^)') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), regexp_replace(s, p, '<$0>'), split(s, p, 2), regexp_replace(s, p, '#') FROM VALUES (0, 'aaKb', 'b{0}(?=\\X[\\x00-\\x20-]){0,2}'), (1, 'kkk1b&\n1', 'b{0}(?=\\X[\\x00-\\x20-]){0,2}'), (2, '0&1ka0', 'b{0}(?=\\X[\\x00-\\x20-]){0,2}') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+'), regexp_substr(s, 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+'), regexp_extract(s, 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+', 0), split(s, 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+', 2) FROM VALUES (0, 'aa_', 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+'), (1, 'a k1', 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+'), (2, 'k&a', 'b+^|\\0141(?<!éé*+\\2(?>\\Dé a)*?)+') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, p), split(s, p), regexp_extract_all(s, p, 0), regexp_extract(s, p, 0) FROM VALUES (0, '\u0301k1aK', '\\p{IsAlphabetic}{0,2}'), (1, 'Kaaaa\n', '\\p{IsAlphabetic}{0,2}'), (2, 'b', '\\p{IsAlphabetic}{0,2}') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)', regexp_replace(s, ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)', '#'), split(s, ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)'), regexp_count(s, ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)') FROM VALUES (0, '\u0085aaaaaa', ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)'), (1, 'a😀ak-', ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)'), (2, 'a', ' |(?i:b{0,2}\\Z|1bab?)a*+(?:|b)') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}'), s RLIKE '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}', regexp_extract(s, '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}', 0), split(s, '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}', 2) FROM VALUES (0, 'a1b', '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}'), (1, ' \n', '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}'), (2, 'kk', '\\h{0}| {1,2}?|\\p{IsAlphabetic}a{2}\\p{Alpha}{1,}') AS t(i, s, p) ORDER BY i;

SELECT split(s, p, 2), regexp_extract(s, p, 0), regexp_extract_all(s, p, 0), regexp_replace(s, p, '#') FROM VALUES (0, 'a_a', '^ [-k\\x00-\\x20]++a|bb|^(?:a|a)*?a{0}\\2'), (1, 'bÉaa\u0085ék\u000d', '^ [-k\\x00-\\x20]++a|bb|^(?:a|a)*?a{0}\\2'), (2, 'babſa', '^ [-k\\x00-\\x20]++a|bb|^(?:a|a)*?a{0}\\2') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '[^KA-Z]\\G{1,2}?b|\\h{2}', regexp_instr(s, '[^KA-Z]\\G{1,2}?b|\\h{2}'), regexp_replace(s, '[^KA-Z]\\G{1,2}?b|\\h{2}', '<$0>'), regexp_extract_all(s, '[^KA-Z]\\G{1,2}?b|\\h{2}', 0) FROM VALUES (0, '\u0301k1k-b1a', '[^KA-Z]\\G{1,2}?b|\\h{2}'), (1, '\u000db', '[^KA-Z]\\G{1,2}?b|\\h{2}'), (2, '&', '[^KA-Z]\\G{1,2}?b|\\h{2}') AS t(i, s, p) ORDER BY i;

SELECT split(s, '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?', 2), regexp_replace(s, '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?', '#'), regexp_extract(s, '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?', 0), regexp_instr(s, '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?') FROM VALUES (0, '\n\nabba', '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?'), (1, 'ba1b1', '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?'), (2, 'ba\na', '|\\z{2,}?(?:a+?[^\\p{L}&&[\\]0-9]\\P{Lu}]\\0141*?(a*b|a *?a)?+| (?:\\Hé++a{0,2}){2}[bé]*?\\u00e9|a\\u00e9(a\\z|ba*+ |a*+a{1,2}?k))(?:\\p{Alpha}{1,}|){1,}b|1(?>)\\1{2,}?') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$'), regexp_extract(s, '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$', 0), regexp_count(s, '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$'), s RLIKE '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$' FROM VALUES (0, '\na', '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$'), (1, 'a', '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$'), (2, 'a&', '( (?!\\p{Alpha}a?éa|\\3{1,2}?a++b?k+|a[k])+)(a{2}){0,2}$') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '\\Z*?', '#'), split(s, '\\Z*?', 2), regexp_count(s, '\\Z*?'), regexp_extract_all(s, '\\Z*?', 0) FROM VALUES (0, 'b', '\\Z*?'), (1, 'kk\n\u00851&', '\\Z*?'), (2, 'k1Kaa\u000d\u0301b', '\\Z*?') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), split(s, p), regexp_replace(s, p, '#'), regexp_extract_all(s, p, 0) FROM VALUES (0, '\n^k', '|1(\\S?+)|b(?>\\z{2,}?ak{1,2}|(é{1,2}?|a|a\\b\\h))'), (1, '0\u0085-', '|1(\\S?+)|b(?>\\z{2,}?ak{1,2}|(é{1,2}?|a|a\\b\\h))'), (2, 'kba1 ab^', '|1(\\S?+)|b(?>\\z{2,}?ak{1,2}|(é{1,2}?|a|a\\b\\h))') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE p, regexp_extract(s, p, 0), regexp_replace(s, p, '<$0>'), regexp_extract_all(s, p, 0) FROM VALUES (0, 'k', '|k{2,}?(?>(b*?a*+|1{2}\\u00e9*a??|b?\\p{Punct}*a.+){0,2}é*+)(?:(a+?||[__\\w]a++){0,2}[\\Wa](?=)a)'), (1, '\n1k\n\nb', '|k{2,}?(?>(b*?a*+|1{2}\\u00e9*a??|b?\\p{Punct}*a.+){0,2}é*+)(?:(a+?||[__\\w]a++){0,2}[\\Wa](?=)a)'), (2, '\nKa1a\u0301', '|k{2,}?(?>(b*?a*+|1{2}\\u00e9*a??|b?\\p{Punct}*a.+){0,2}é*+)(?:(a+?||[__\\w]a++){0,2}[\\Wa](?=)a)') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, '(?i:\\ba*?|(?:))+?b', 0), regexp_replace(s, '(?i:\\ba*?|(?:))+?b', '#'), regexp_instr(s, '(?i:\\ba*?|(?:))+?b'), split(s, '(?i:\\ba*?|(?:))+?b') FROM VALUES (0, 'b1aa\n1ak', '(?i:\\ba*?|(?:))+?b'), (1, 'b1\na1&a', '(?i:\\ba*?|(?:))+?b'), (2, '\nbb_b1', '(?i:\\ba*?|(?:))+?b') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++', '#'), split(s, '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++'), regexp_count(s, '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++'), regexp_substr(s, '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++') FROM VALUES (0, '1', '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++'), (1, '_aa', '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++'), (2, 'kabb1', '([^\\v]*? {1,2}?()1{2,}?){1,2}|k{1,2}b{1,2}?(?!(a*+kk)\\11*+\\x61?|1){1,2}(?>a{2}(k\\h|a)|(?:éa?+a{2}a*|)|\\p{L}(?:a{0}\\G))++') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_extract(s, p, 0), split(s, p), split(s, p, 2) FROM VALUES (0, 'kKaÉ1bba', '(?=\\D(|\\G?|\\0141{0,2}a )*||  ?)??[[_]]|\\z'), (1, 'a1K\na', '(?=\\D(|\\G?|\\0141{0,2}a )*||  ?)??[[_]]|\\z'), (2, 'a\nb\n', '(?=\\D(|\\G?|\\0141{0,2}a )*||  ?)??[[_]]|\\z') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, p), regexp_extract_all(s, p, 0), split(s, p, 2), split(s, p) FROM VALUES (0, '1\n\nka 1', '|1{1,2}b'), (1, '11bK', '|1{1,2}b'), (2, 'ſ\u000da1', '|1{1,2}b') AS t(i, s, p) ORDER BY i;

SELECT split(s, p), split(s, p, 2), regexp_count(s, p), regexp_extract_all(s, p, 0) FROM VALUES (0, 'a\nKa\u00850k ', '(\\3|$)'), (1, '11😀a&a', '(\\3|$)'), (2, '\n\na\u0085\na_', '(\\3|$)') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_extract(s, p, 0), split(s, p, 2), s RLIKE p FROM VALUES (0, '1a1a ak\n', '(?>b??(?!aa{2})||)(?:([_é&&[é-ü\\s\\v]]*?)é|\\G{2,}?)+k'), (1, '1a&ſb😀\u0301', '(?>b??(?!aa{2})||)(?:([_é&&[é-ü\\s\\v]]*?)é|\\G{2,}?)+k'), (2, 'k', '(?>b??(?!aa{2})||)(?:([_é&&[é-ü\\s\\v]]*?)é|\\G{2,}?)+k') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)'), s RLIKE '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)', split(s, '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)'), regexp_extract_all(s, '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)', 0) FROM VALUES (0, 'kaa1kKa', '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)'), (1, ']a\nak1', '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)'), (2, '\nk\n', '|(?:\\B??\\2++)b|(?=(?>a{1,2}?a|\\3a?a)k(?<=a|.${2} +?)|(😀|ab|a[A-Z- ]a)|\\2\\Z)') AS t(i, s, p) ORDER BY i;

SELECT split(s, '\\Bk*', 2), regexp_instr(s, '\\Bk*'), regexp_replace(s, '\\Bk*', '<$0>'), s RLIKE '\\Bk*' FROM VALUES (0, '\n', '\\Bk*'), (1, '1]\nba ', '\\Bk*'), (2, 'é', '\\Bk*') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_extract(s, p, 0), regexp_replace(s, p, '#'), regexp_count(s, p) FROM VALUES (0, 'bakbéak', '(?>\\w*?\\x61|  )*|[0-9K]*+'), (1, '\n\n]b1', '(?>\\w*?\\x61|  )*|[0-9K]*+'), (2, 'a', '(?>\\w*?\\x61|  )*|[0-9K]*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), split(s, p), regexp_substr(s, p), regexp_extract_all(s, p, 0) FROM VALUES (0, 'akbk\nſa', 'a\\1*?|é{2}a??|'), (1, '\nkéſ^bÉa', 'a\\1*?|é{2}a??|'), (2, 'ſ\n ſ', 'a\\1*?|é{2}a??|') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE p, regexp_count(s, p), split(s, p), regexp_substr(s, p) FROM VALUES (0, '&a_', '(()a|k){2}b{0,2}'), (1, '0', '(()a|k){2}b{0,2}'), (2, 'ab', '(()a|k){2}b{0,2}') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), s RLIKE p, regexp_count(s, p), split(s, p, 2) FROM VALUES (0, '😀aa\na\u000d1\n', 'b((?<=ka+$a){2}(?:|)+?|[[^a-c1]\\W]+é|(?:[^\\WA-Z]a{0,2}é||a{0,2}b){2})'), (1, '\u000d0\u0085\n\nK', 'b((?<=ka+$a){2}(?:|)+?|[[^a-c1]\\W]+é|(?:[^\\WA-Z]a{0,2}é||a{0,2}b){2})'), (2, 'k\n1a', 'b((?<=ka+$a){2}(?:|)+?|[[^a-c1]\\W]+é|(?:[^\\WA-Z]a{0,2}é||a{0,2}b){2})') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)'), s RLIKE '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)', split(s, '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)'), regexp_extract_all(s, '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)', 0) FROM VALUES (0, 'kbka\n1k', '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)'), (1, 'a', '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)'), (2, '😀', '[_&&[^ak]]+?[ ab-z]*|(\\Rb \\2|\\Qa.\\E{1,}a{0,2}\\x{1F600}*?|)') AS t(i, s, p) ORDER BY i;

SELECT split(s, 'b|\\1b'), regexp_extract_all(s, 'b|\\1b', 0), s RLIKE 'b|\\1b', regexp_replace(s, 'b|\\1b', '#') FROM VALUES (0, '😀\nba1', 'b|\\1b'), (1, ' ', 'b|\\1b'), (2, 'bk^&-Kb', 'b|\\1b') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+', '#'), s RLIKE 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+', regexp_substr(s, 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+'), split(s, 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+') FROM VALUES (0, 'k\n1bkKb', 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+'), (1, 'baa\u03011k\n', 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+'), (2, 'k\u000dkb', 'ak|b{1,2}|[1]((?:|é\\p{L}\\x{1F600}*?|\\B))+\\p{Lu}*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)'), split(s, 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)'), regexp_extract_all(s, 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)', 0), s RLIKE 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)' FROM VALUES (0, ' é\n', 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)'), (1, '\nbkbka a', 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)'), (2, 'a😀b bb', 'b[a\\v]|é{1,}k{2}(😀?+a(?:a)a{1,2}?|(?=aa)+?)') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_instr(s, p), s RLIKE p, regexp_substr(s, p) FROM VALUES (0, 'aſſ\na \nb', '(?i:[ké-ü]|b)a'), (1, 'aa&aaſ\u000d', '(?i:[ké-ü]|b)a'), (2, ' ', '(?i:[ké-ü]|b)a') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), split(s, p, 2), regexp_substr(s, p), regexp_instr(s, p) FROM VALUES (0, '😀a\u0301\n1\n', 'é*|(\\H)'), (1, 'b', 'é*|(\\H)'), (2, 'abba\n_', 'é*|(\\H)') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀'), regexp_replace(s, '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀', '<$0>'), regexp_replace(s, '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀', '#'), s RLIKE '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀' FROM VALUES (0, '1a\n&aé_\n', '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀'), (1, 'k1KK', '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀'), (2, '1ak1 K', '(?=(?:||b*+a\\V?+k)??aa\\2??|a{1,}(\\x61?b)??){2,}?([^\\va]|\\D){1,2}?|\\d{2}(b*+(?:)()++a{0}|(?:ab{1,2})aa+){0,2}|😀') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), regexp_replace(s, p, '<$0>'), regexp_count(s, p), split(s, p) FROM VALUES (0, ']😀1\n', '(\\pN|a{1,}[K]{1,2})*+'), (1, 'aa\nka\na\n', '(\\pN|a{1,}[K]{1,2})*+'), (2, 'ka\nk^1-', '(\\pN|a{1,}[K]{1,2})*+') AS t(i, s, p) ORDER BY i;

SELECT split(s, 'k\\Qa.\\E{1,2}(é)++'), regexp_instr(s, 'k\\Qa.\\E{1,2}(é)++'), regexp_extract_all(s, 'k\\Qa.\\E{1,2}(é)++', 0), regexp_replace(s, 'k\\Qa.\\E{1,2}(é)++', '#') FROM VALUES (0, '1b', 'k\\Qa.\\E{1,2}(é)++'), (1, 'b', 'k\\Qa.\\E{1,2}(é)++'), (2, '\n\u0301b1kk', 'k\\Qa.\\E{1,2}(é)++') AS t(i, s, p) ORDER BY i;

SELECT split(s, '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])', 2), split(s, '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])'), regexp_substr(s, '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])'), regexp_instr(s, '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])') FROM VALUES (0, 'a', '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])'), (1, ' 1k', '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])'), (2, 'kb\nKkkbé', '(?<=ba(?:){2})((?<!\\H\\p{IsAlphabetic}a|)b+?| )?[a](?:|(?<=){2}aé?|a)?|é{1,2}?(a??1?+|\\Sé(aa{1,2}?)|(?:a*?k*ab)++(?>\\B{0})\\B++){0}[^\\x00-\\x20](b{2,}?[^\\w- ])') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '\\d(?:)b{0,2}()'), regexp_replace(s, '\\d(?:)b{0,2}()', '#'), s RLIKE '\\d(?:)b{0,2}()', regexp_extract_all(s, '\\d(?:)b{0,2}()', 0) FROM VALUES (0, 'a', '\\d(?:)b{0,2}()'), (1, '1', '\\d(?:)b{0,2}()'), (2, '0akbſ-É', '\\d(?:)b{0,2}()') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE p, regexp_extract_all(s, p, 0), split(s, p), regexp_count(s, p) FROM VALUES (0, 'akkk', 'b1??|b'), (1, '1ka', 'b1??|b'), (2, 'kb-a', 'b1??|b') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '\\P{L}', regexp_replace(s, '\\P{L}', '<$0>'), split(s, '\\P{L}', 2), regexp_replace(s, '\\P{L}', '#') FROM VALUES (0, 'b]abbb1', '\\P{L}'), (1, '^\u0301a', '\\P{L}'), (2, 'kb1 b_', '\\P{L}') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'k(?<=[A-ZK]aa++\\W*+)', '<$0>'), regexp_substr(s, 'k(?<=[A-ZK]aa++\\W*+)'), s RLIKE 'k(?<=[A-ZK]aa++\\W*+)', regexp_count(s, 'k(?<=[A-ZK]aa++\\W*+)') FROM VALUES (0, 'ba11a&k1', 'k(?<=[A-ZK]aa++\\W*+)'), (1, 'Kbaka-b', 'k(?<=[A-ZK]aa++\\W*+)'), (2, '&aak\n\n', 'k(?<=[A-ZK]aa++\\W*+)') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|'), regexp_extract_all(s, '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|', 0), regexp_replace(s, '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|', '#'), split(s, '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|') FROM VALUES (0, 'k^kbkbk', '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|'), (1, 'ſa1a\u0301b]1', '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|'), (2, '0k b1É', '((|\\p{L}k{1,2})a+?) \\d{2}[K_]|') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), regexp_substr(s, p), regexp_instr(s, p), regexp_count(s, p) FROM VALUES (0, 'ſ]k', '[\\wé]|\\2(?:\\p{Lu}\\u00e9)+?.*+a'), (1, 'a0^ak', '[\\wé]|\\2(?:\\p{Lu}\\u00e9)+?.*+a'), (2, 'b1b a', '[\\wé]|\\2(?:\\p{Lu}\\u00e9)+?.*+a') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, '(){0}'), regexp_extract_all(s, '(){0}', 0), s RLIKE '(){0}', regexp_extract(s, '(){0}', 0) FROM VALUES (0, 'kkkak', '(){0}'), (1, '   \n', '(){0}'), (2, 'b1\nb', '(){0}') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?', 0), s RLIKE 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?', regexp_replace(s, 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?', '#'), split(s, 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?', 2) FROM VALUES (0, '\u0085a1', 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?'), (1, '11&Kk', 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?'), (2, '^', 'k|(?:a?+(ab|b)*a1{1,2}?)\\Gé{0} |é\\p{Lu}{1,2}?') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '#'), regexp_count(s, p), regexp_instr(s, p), regexp_substr(s, p) FROM VALUES (0, '&\na', '(?:(){2}a{2})??(){1,2}|\\p{Alpha}{0} *+'), (1, 'ka', '(?:(){2}a{2})??(){1,2}|\\p{Alpha}{0} *+'), (2, '\naa0bb', '(?:(){2}a{2})??(){1,2}|\\p{Alpha}{0} *+') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '\\s| a', '<$0>'), regexp_extract(s, '\\s| a', 0), regexp_substr(s, '\\s| a'), regexp_replace(s, '\\s| a', '#') FROM VALUES (0, 'kb', '\\s| a'), (1, 'kkéaa1', '\\s| a'), (2, '^a1', '\\s| a') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a', regexp_replace(s, '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a', '#'), split(s, '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a'), regexp_extract_all(s, '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a', 0) FROM VALUES (0, '\u0301\nb', '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a'), (1, 'aa_\n\u0085b', '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a'), (2, 'ſbaa', '[\\wA-Z]{1,2}?(?!(?i:a))\\z{2}|b{2}a') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'a{1,2}?', '#'), split(s, 'a{1,2}?'), regexp_substr(s, 'a{1,2}?'), split(s, 'a{1,2}?', 2) FROM VALUES (0, 'a\na \n', 'a{1,2}?'), (1, 'k1\n ', 'a{1,2}?'), (2, 'Kka1b', 'a{1,2}?') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, '|b\\b\\Z'), regexp_instr(s, '|b\\b\\Z'), regexp_count(s, '|b\\b\\Z'), regexp_replace(s, '|b\\b\\Z', '#') FROM VALUES (0, 'ba', '|b\\b\\Z'), (1, 'baka', '|b\\b\\Z'), (2, '\n^1', '|b\\b\\Z') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, '(?:)\\w{0}|[a]', 0), split(s, '(?:)\\w{0}|[a]'), regexp_replace(s, '(?:)\\w{0}|[a]', '<$0>'), split(s, '(?:)\\w{0}|[a]', 2) FROM VALUES (0, '^1aabbaé', '(?:)\\w{0}|[a]'), (1, '\na1\nkK&a', '(?:)\\w{0}|[a]'), (2, 'ak', '(?:)\\w{0}|[a]') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE p, split(s, p, 2), regexp_extract_all(s, p, 0), regexp_replace(s, p, '#') FROM VALUES (0, 'Kb^k1a', '\\Qa.\\E(?!(a{1,2}?b)\\3{0,2}|(b{1,2}?a\\p{Lower})*?b)(?:a{2}ba[ b-z-]?)(?!1{2,}?b)|\\u00e9(?>é|\\1*+|)\\V*b?'), (1, '_ka\n', '\\Qa.\\E(?!(a{1,2}?b)\\3{0,2}|(b{1,2}?a\\p{Lower})*?b)(?:a{2}ba[ b-z-]?)(?!1{2,}?b)|\\u00e9(?>é|\\1*+|)\\V*b?'), (2, '\u000d11a', '\\Qa.\\E(?!(a{1,2}?b)\\3{0,2}|(b{1,2}?a\\p{Lower})*?b)(?:a{2}ba[ b-z-]?)(?!1{2,}?b)|\\u00e9(?>é|\\1*+|)\\V*b?') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, 'b(?:\\p{Lower}1?)??a??b'), split(s, 'b(?:\\p{Lower}1?)??a??b', 2), regexp_substr(s, 'b(?:\\p{Lower}1?)??a??b'), regexp_extract(s, 'b(?:\\p{Lower}1?)??a??b', 0) FROM VALUES (0, '&& ', 'b(?:\\p{Lower}1?)??a??b'), (1, 'a1bkak\n\n', 'b(?:\\p{Lower}1?)??a??b'), (2, 'b', 'b(?:\\p{Lower}1?)??a??b') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), split(s, p, 2), regexp_count(s, p), s RLIKE p FROM VALUES (0, 'a\u000d10aKa', '(?<!\\S\\x61?|(?<!a{1,2}?ka){1,2}?bka+?){2,}?'), (1, 'ſ\na1\n', '(?<!\\S\\x61?|(?<!a{1,2}?ka){1,2}?bka+?){2,}?'), (2, 'bab^bK', '(?<!\\S\\x61?|(?<!a{1,2}?ka){1,2}?bka+?){2,}?') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), regexp_replace(s, p, '#'), regexp_replace(s, p, '<$0>'), split(s, p) FROM VALUES (0, 'b', 'a{1,2}?\\b[\\w&&[[1]]]|(?i:[^_]\\3 {0,2}[k0-9k])'), (1, 'ab-a', 'a{1,2}?\\b[\\w&&[[1]]]|(?i:[^_]\\3 {0,2}[k0-9k])'), (2, 'b\nb1', 'a{1,2}?\\b[\\w&&[[1]]]|(?i:[^_]\\3 {0,2}[k0-9k])') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE 'b(?:b)', regexp_extract(s, 'b(?:b)', 0), regexp_count(s, 'b(?:b)'), regexp_substr(s, 'b(?:b)') FROM VALUES (0, '1ka', 'b(?:b)'), (1, '1\u000d\n\u000d1\nk', 'b(?:b)'), (2, 'b\n', 'b(?:b)') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??', '#'), regexp_extract_all(s, 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??', 0), regexp_count(s, 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??'), split(s, 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??') FROM VALUES (0, '1', 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??'), (1, '1]kkÉa', 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??'), (2, 'a\u0301 k\u0301', 'a|b{0}|((?<=\\D{2})\\G{1,}(?!k\\va\\pN)++|(bé|a{1,2}[&&[ [^1]]][é\\x00-\\x20]b{0,2})\\p{Punct}é|([^1A-Zé-ü]a+a\\p{Lower})${0,2}\\3{2,}?)??') AS t(i, s, p) ORDER BY i;

SELECT split(s, p, 2), regexp_count(s, p), regexp_substr(s, p), regexp_replace(s, p, '<$0>') FROM VALUES (0, 'kk11a]k', 'b++a(?:[b]{0})é{1,2}?| {0,2}'), (1, 'aba', 'b++a(?:[b]{0})é{1,2}?| {0,2}'), (2, '\u0085_kbkb1', 'b++a(?:[b]{0})é{1,2}?| {0,2}') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, 'é\\z*+'), regexp_substr(s, 'é\\z*+'), regexp_instr(s, 'é\\z*+'), regexp_extract(s, 'é\\z*+', 0) FROM VALUES (0, 'aba😀', 'é\\z*+'), (1, '_ab', 'é\\z*+'), (2, '1\n', 'é\\z*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'b{2}', '<$0>'), regexp_count(s, 'b{2}'), regexp_extract(s, 'b{2}', 0), regexp_replace(s, 'b{2}', '#') FROM VALUES (0, 'aKaaka', 'b{2}'), (1, ' a', 'b{2}'), (2, 'k', 'b{2}') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, p), regexp_extract(s, p, 0), regexp_count(s, p), regexp_replace(s, p, '#') FROM VALUES (0, 'a k1\n_', '(?:(a\\P{L}{2})?(\\p{Lu}{2,}?é|a*[b-z]{1,2}?a*+a)++)\\V??'), (1, 'a\n', '(?:(a\\P{L}{2})?(\\p{Lu}{2,}?é|a*[b-z]{1,2}?a*+a)++)\\V??'), (2, 'b\n1\nba', '(?:(a\\P{L}{2})?(\\p{Lu}{2,}?é|a*[b-z]{1,2}?a*+a)++)\\V??') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, 'a+?\\Z', 0), regexp_extract(s, 'a+?\\Z', 0), split(s, 'a+?\\Z'), regexp_substr(s, 'a+?\\Z') FROM VALUES (0, ' ', 'a+?\\Z'), (1, 'ba', 'a+?\\Z'), (2, '&bbk ', 'a+?\\Z') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, '\\p{Lu}\\A{0}1|'), split(s, '\\p{Lu}\\A{0}1|', 2), split(s, '\\p{Lu}\\A{0}1|'), s RLIKE '\\p{Lu}\\A{0}1|' FROM VALUES (0, 'é', '\\p{Lu}\\A{0}1|'), (1, '1\n', '\\p{Lu}\\A{0}1|'), (2, '\n^', '\\p{Lu}\\A{0}1|') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '<$0>'), regexp_substr(s, p), regexp_instr(s, p), regexp_replace(s, p, '#') FROM VALUES (0, '\u0085aK1ka\n', '(?:\\W(?<!é??){1,2}b{1,2}\\S)|(?i:b?+(?:1?a1b|.[\\wA-Z]\\u00e9)??|)(a\\2{1,2} ?)+?| '), (1, '\u0301\u0085\nb😀k😀', '(?:\\W(?<!é??){1,2}b{1,2}\\S)|(?i:b?+(?:1?a1b|.[\\wA-Z]\\u00e9)??|)(a\\2{1,2} ?)+?| '), (2, '\u0085ak\u0301bb', '(?:\\W(?<!é??){1,2}b{1,2}\\S)|(?i:b?+(?:1?a1b|.[\\wA-Z]\\u00e9)??|)(a\\2{1,2} ?)+?| ') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, p), regexp_extract_all(s, p, 0), regexp_substr(s, p), split(s, p) FROM VALUES (0, 'k11', 'b??\\v{1,2}?|'), (1, '\u000d\n', 'b??\\v{1,2}?|'), (2, '😀bſ-Ka', 'b??\\v{1,2}?|') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '\\V*?[^K]b{1,}(|){1,2}?|\\1a', regexp_extract_all(s, '\\V*?[^K]b{1,}(|){1,2}?|\\1a', 0), regexp_instr(s, '\\V*?[^K]b{1,}(|){1,2}?|\\1a'), split(s, '\\V*?[^K]b{1,}(|){1,2}?|\\1a') FROM VALUES (0, '\nba', '\\V*?[^K]b{1,}(|){1,2}?|\\1a'), (1, 'b', '\\V*?[^K]b{1,}(|){1,2}?|\\1a'), (2, '1\nkbaK a', '\\V*?[^K]b{1,}(|){1,2}?|\\1a') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, 'a(?>aa*?)b|bb+?b\\X{0}|^', '#'), s RLIKE 'a(?>aa*?)b|bb+?b\\X{0}|^', regexp_extract(s, 'a(?>aa*?)b|bb+?b\\X{0}|^', 0), split(s, 'a(?>aa*?)b|bb+?b\\X{0}|^', 2) FROM VALUES (0, 'b1b', 'a(?>aa*?)b|bb+?b\\X{0}|^'), (1, 'akkK0', 'a(?>aa*?)b|bb+?b\\X{0}|^'), (2, '1bb&1ab', 'a(?>aa*?)b|bb+?b\\X{0}|^') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), split(s, p), regexp_replace(s, p, '<$0>'), regexp_substr(s, p) FROM VALUES (0, '\u000db\u0085É\u000daa', 'b{1,2}(?:(?=a{1,2}?a|a{2}\\3a)+\\pN)|'), (1, '\nÉkkk\n', 'b{1,2}(?:(?=a{1,2}?a|a{2}\\3a)+\\pN)|'), (2, 'Éb0ak-k&', 'b{1,2}(?:(?=a{1,2}?a|a{2}\\3a)+\\pN)|') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)', 0), regexp_replace(s, '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)', '#'), regexp_extract(s, '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)', 0), regexp_substr(s, '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)') FROM VALUES (0, '😀', '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)'), (1, 'kkKkk00', '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)'), (2, 'k', '[^é]{1,2}(?=(?<!|a?\\Qa.\\Ea\\p{Punct}??|k*?)+?)') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), split(s, p), regexp_extract(s, p, 0), regexp_substr(s, p) FROM VALUES (0, 'ſ\n', 'b?a*?|'), (1, 'b1baa', 'b?a*?|'), (2, '\nKa', 'b?a*?|') AS t(i, s, p) ORDER BY i;

SELECT regexp_instr(s, 'é{1,2}()++|\\2'), regexp_extract_all(s, 'é{1,2}()++|\\2', 0), regexp_replace(s, 'é{1,2}()++|\\2', '<$0>'), regexp_count(s, 'é{1,2}()++|\\2') FROM VALUES (0, 'kba', 'é{1,2}()++|\\2'), (1, 'k&aa', 'é{1,2}()++|\\2'), (2, 'bk k\né', 'é{1,2}()++|\\2') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, '[^a-c]a{1,2}|a', 0), s RLIKE '[^a-c]a{1,2}|a', regexp_replace(s, '[^a-c]a{1,2}|a', '<$0>'), regexp_count(s, '[^a-c]a{1,2}|a') FROM VALUES (0, 'akabkaa', '[^a-c]a{1,2}|a'), (1, '&\u0085aa', '[^a-c]a{1,2}|a'), (2, 'a', '[^a-c]a{1,2}|a') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|', regexp_substr(s, 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|'), regexp_instr(s, 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|'), regexp_replace(s, 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|', '<$0>') FROM VALUES (0, '_a\u0301', 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|'), (1, 'bkk\n\u000dba', 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|'), (2, '1a\n ak&-', 'k(\\s|é[a&&[^é]0-9]\\d{0,2})|') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a', 0), regexp_replace(s, '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a', '<$0>'), regexp_replace(s, '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a', '#'), regexp_count(s, '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a') FROM VALUES (0, 'a\n\u000d', '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a'), (1, 'abk0ba1\n', '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a'), (2, 'K1akKa1b', '|b*+k{1,2}(?!(?>a{0,2}a{1,2}?[_[éb-z]]b)\\G|(?!a?+) )+?a') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)', 0), regexp_substr(s, '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)'), regexp_count(s, '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)'), regexp_extract_all(s, '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)', 0) FROM VALUES (0, 'k]aKkK', '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)'), (1, '\na\u0085\u00851a', '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)'), (2, 'b1', '((?=a ){2}|(?<!\\3\\Qa.\\Eaa|a{1,})+|)a[&&[1\\p{L}&&[\\v]]\\W\\x00-\\x20]{1,}(?:ba\\3{1,2}?b++)') AS t(i, s, p) ORDER BY i;

SELECT split(s, 'a||(){0,2}'), regexp_replace(s, 'a||(){0,2}', '#'), s RLIKE 'a||(){0,2}', regexp_substr(s, 'a||(){0,2}') FROM VALUES (0, 'aa\u0301\n ', 'a||(){0,2}'), (1, 'a1\n-', 'a||(){0,2}'), (2, 'bb\u0301', 'a||(){0,2}') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), split(s, p, 2), regexp_extract_all(s, p, 0), split(s, p) FROM VALUES (0, '1\u0085ak', '(\\3)*+b{1,2}?(?:\\d(?i:a|a))*+é|((a|\\p{Lower}a)+éb)|'), (1, 'a0\nba', '(\\3)*+b{1,2}?(?:\\d(?i:a|a))*+é|((a|\\p{Lower}a)+éb)|'), (2, '1ab', '(\\3)*+b{1,2}?(?:\\d(?i:a|a))*+é|((a|\\p{Lower}a)+éb)|') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), split(s, p, 2), regexp_extract(s, p, 0), split(s, p) FROM VALUES (0, '\nbK\n', '([^\\x00-\\x20\\v\\x00-\\x20]++é??([-b-z]|a{2,}?)*){2}k*|\\p{Punct}|b'), (1, 'b\n1a0', '([^\\x00-\\x20\\v\\x00-\\x20]++é??([-b-z]|a{2,}?)*){2}k*|\\p{Punct}|b'), (2, ']\n', '([^\\x00-\\x20\\v\\x00-\\x20]++é??([-b-z]|a{2,}?)*){2}k*|\\p{Punct}|b') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, p), regexp_replace(s, p, '#'), regexp_instr(s, p), regexp_extract(s, p, 0) FROM VALUES (0, 'b-\u0085a', '()|😀b{1,}'), (1, 'k', '()|😀b{1,}'), (2, 'a\nk\n', '()|😀b{1,}') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), s RLIKE p, regexp_replace(s, p, '<$0>'), regexp_count(s, p) FROM VALUES (0, ' a\nbbK1a', '(?:bb{0,2}\\z)a'), (1, '\u03011😀_é\n', '(?:bb{0,2}\\z)a'), (2, '\nK]ſaka', '(?:bb{0,2}\\z)a') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, 'a{1,2}k{2,}?|\\G', 0), split(s, 'a{1,2}k{2,}?|\\G'), regexp_count(s, 'a{1,2}k{2,}?|\\G'), s RLIKE 'a{1,2}k{2,}?|\\G' FROM VALUES (0, 'ka1', 'a{1,2}k{2,}?|\\G'), (1, 'ſ^', 'a{1,2}k{2,}?|\\G'), (2, '1É1b\n', 'a{1,2}k{2,}?|\\G') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '#'), regexp_extract_all(s, p, 0), regexp_instr(s, p), regexp_replace(s, p, '<$0>') FROM VALUES (0, 'K \u0301-0aa', '(?! b{1,2}?|\\2ba)|(?<!éé+?1{1,2}(é)||(?: k|é*?aa{2,}?\\2{1,2}|\\W{0}a++){0}a){1,2}?'), (1, 'aba10', '(?! b{1,2}?|\\2ba)|(?<!éé+?1{1,2}(é)||(?: k|é*?aa{2,}?\\2{1,2}|\\W{0}a++){0}a){1,2}?'), (2, 'b1k^1', '(?! b{1,2}?|\\2ba)|(?<!éé+?1{1,2}(é)||(?: k|é*?aa{2,}?\\2{1,2}|\\W{0}a++){0}a){1,2}?') AS t(i, s, p) ORDER BY i;

SELECT split(s, '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))'), regexp_replace(s, '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))', '#'), s RLIKE '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))', regexp_replace(s, '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))', '<$0>') FROM VALUES (0, '1abaſ', '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))'), (1, '\u0085😀a', '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))'), (2, '\u000db', '(ab|(\\v{0,2}\\P{L}*+|ab?+aa))') AS t(i, s, p) ORDER BY i;

SELECT s RLIKE '(?:|\\p{L}(?:)+?)', regexp_replace(s, '(?:|\\p{L}(?:)+?)', '#'), regexp_replace(s, '(?:|\\p{L}(?:)+?)', '<$0>'), regexp_instr(s, '(?:|\\p{L}(?:)+?)') FROM VALUES (0, '\u03011\n\n', '(?:|\\p{L}(?:)+?)'), (1, '\u0085k0-^_', '(?:|\\p{L}(?:)+?)'), (2, 'bbk&a', '(?:|\\p{L}(?:)+?)') AS t(i, s, p) ORDER BY i;

SELECT regexp_count(s, p), s RLIKE p, regexp_replace(s, p, '<$0>'), split(s, p) FROM VALUES (0, '1b\nbÉ&01', '1{1,}[-a_]|(?=aaa{1,2})(^a*+)+\\2[^K-]'), (1, '\n_a', '1{1,}[-a_]|(?=aaa{1,2})(^a*+)+\\2[^K-]'), (2, 'ab', '1{1,}[-a_]|(?=aaa{1,2})(^a*+)+\\2[^K-]') AS t(i, s, p) ORDER BY i;

SELECT regexp_substr(s, p), regexp_count(s, p), regexp_instr(s, p), regexp_replace(s, p, '<$0>') FROM VALUES (0, 'aa\u0085', '\\R{1,2}?'), (1, 'a10\nb_ſa', '\\R{1,2}?'), (2, 'k&1\na 1É', '\\R{1,2}?') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract_all(s, p, 0), regexp_replace(s, p, '#'), split(s, p), regexp_count(s, p) FROM VALUES (0, 'kbkébaK', 'b[^a]|(?i:1)\\Bk+a?'), (1, 'bk😀\n', 'b[^a]|(?i:1)\\Bk+a?'), (2, 'k😀\n11a\u0301K', 'b[^a]|(?i:1)\\Bk+a?') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, p, '#'), regexp_extract_all(s, p, 0), regexp_instr(s, p), regexp_extract(s, p, 0) FROM VALUES (0, 'É-b', 'b(\\Z(?![1K_]?|)?+)(?:b1)b| (b *+)'), (1, 'K\n\u0085aa', 'b(\\Z(?![1K_]?|)?+)(?:b1)b| (b *+)'), (2, '\n&k\na1b', 'b(\\Z(?![1K_]?|)?+)(?:b1)b| (b *+)') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract(s, p, 0), regexp_extract_all(s, p, 0), s RLIKE p, regexp_substr(s, p) FROM VALUES (0, 'ak\u000dé', '|b{0}\\x61{1,2}?|a\\X{0,2}\\b*+'), (1, 'a^\n1é\n', '|b{0}\\x61{1,2}?|a\\X{0,2}\\b*+'), (2, 'b1a\u0301É', '|b{0}\\x61{1,2}?|a\\X{0,2}\\b*+') AS t(i, s, p) ORDER BY i;

SELECT regexp_replace(s, '\\d{0,2}( {2,}?|b??)+?', '<$0>'), regexp_extract(s, '\\d{0,2}( {2,}?|b??)+?', 0), regexp_extract_all(s, '\\d{0,2}( {2,}?|b??)+?', 0), regexp_instr(s, '\\d{0,2}( {2,}?|b??)+?') FROM VALUES (0, 'k', '\\d{0,2}( {2,}?|b??)+?'), (1, ' \u0301ab', '\\d{0,2}( {2,}?|b??)+?'), (2, ' ]a10 ', '\\d{0,2}( {2,}?|b??)+?') AS t(i, s, p) ORDER BY i;

SELECT regexp_extract('a{,2}', 'a{,2}', 0);

SELECT split('a{,2}', 'a{,2}');

SELECT regexp_extract('a-1', '[a-\\d]', 0);

SELECT split('a-1', '[a-\\d]');

SELECT regexp_extract('y', '\\y', 0);

SELECT split('y', '\\y');

SELECT regexp_extract('a', '(?P<n>a)', 0);

SELECT split('a', '(?P<n>a)');

SELECT regexp_extract('a', 'a**', 0);

SELECT split('a', 'a**');

SELECT regexp_extract('a', '+a', 0);

SELECT split('a', '+a');

SELECT regexp_extract('a', '(', 0);

SELECT split('a', '(');

SELECT regexp_extract('a', ')', 0);

SELECT split('a', ')');

SELECT regexp_extract('a', '[', 0);

SELECT split('a', '[');

SELECT regexp_extract('a', '\\C', 0);

SELECT split('a', '\\C');

SELECT regexp_extract('1', '\\p{^L}', 0);

SELECT split('1', '\\p{^L}');

SELECT regexp_extract('a{', 'a{', 0);

SELECT split('a{', 'a{');

SELECT regexp_extract('a', '\\p{Foo}', 0);

SELECT split('a', '\\p{Foo}');

SELECT regexp_extract('a', '[z-a]', 0);

SELECT split('a', '[z-a]');

SELECT regexp_extract('a', '\\N', 0);

SELECT split('a', '\\N');

SELECT regexp_extract('a', '\\K', 0);

SELECT split('a', '\\K');
