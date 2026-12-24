-- String functions at the edges the argument sweep (test/fuzz/args_sweep.py, seed 187007404) found: Spark's INT
-- position arithmetic, UTF-16 character classes and java.util.regex replacement.

-- substr / substring: UTF8String.substringSQL in int arithmetic (the omitted length is Integer.MAX_VALUE); BINARY is
-- ByteArray.subStringSQL, whose bytes.length - start wraps around
SELECT substr('Spark SQL', -2147483648), substring('Spark SQL' FROM -2147483648), substr('Spark SQL' FROM 9223372036854775807L),
       substr('Spark SQL', 2147483647), substr('Spark SQL', -3, 2147483647), substr('日本語', -2147483648);

SELECT hex(substr(x'010203', -2147483648)), hex(substr(x'010203', -2)), hex(substr(x'010203', 4)), hex(substr(x'010203', -5, 3));

SELECT substr(x, -2147483648), substr(x, p) FROM VALUES ('Spark SQL', 9223372036854775807L), ('ab', -1L), (NULL, 1L) AS t(x, p);

-- overlay: pos - 1 and pos + length wrap around in int
SELECT overlay('Spark SQL' PLACING 'tructured' FROM 2147483647 FOR 4), overlay('Spark SQL' PLACING 'tructured' FROM -2147483648 FOR 4),
       overlay('Spark SQL' PLACING 'CORE' FROM 2147483647), hex(overlay(x'0102' PLACING x'ff' FROM 2147483647 FOR 4));

-- the default FOR is the replacement's length: characters of a string, bytes of a binary
SELECT hex(overlay(encode('Spark SQL', 'utf-8') PLACING encode('日本語', 'utf-8') FROM 6)), overlay('Spark SQL' PLACING '日本語' FROM 6),
       hex(overlay(encode('Spark SQL', 'utf-8') PLACING encode('日本語', 'utf-8') FROM 6 FOR -1));

-- mask: Character.getType of each UTF-16 char (a supplementary character is two surrogates, "other")
SELECT mask('é'), mask('ǅªⒶⅠAa1٣!'), mask('𝐀𝐚'), mask('A𝐀', 'Q', 'q', 'd', 'o'), mask('Ab1-', '😀'), mask('Éé日9');

SELECT mask(x) FROM VALUES ('é'), ('AbCD123-@$#'), (NULL), ('Ünïcödé 42') AS t(x);

-- sentences: every sentence BreakIterator finds, also one without words; a word starts with a letter or digit
SELECT sentences(''), sentences(' '), sentences('%_'), sentences('😀'), sentences('Hi there. ! How?'),
       sentences('Hi there! Good morning.'), sentences('é bien! 😀 Ok');

SELECT sentences(x) FROM VALUES (' '), ('Hi there! Good morning.'), (NULL), ('\t\n'), ('%_') AS t(x);

-- regexp_replace: Matcher.find (the empty match at the end of '.*') and Java's replacement syntax
SELECT regexp_replace('100-200', '.*', 'num'), regexp_replace('100-200', 'x*', '-'), regexp_replace('', '.*', 'e'),
       regexp_replace('日本語', '.*', 'num'), regexp_replace('abc', '', '|');

SELECT regexp_replace('100-200', '(\\d+)', 'a\\b'), regexp_replace('100-200', '(\\d+)', '<$10>'),
       regexp_replace('100-200', '(\\d+)', '\\$1'), regexp_replace('x', '(a)', '$2'), regexp_replace('ab', '(a)|(b)', '[$2]');

SELECT regexp_replace('100-200', '(\\d+)', x) FROM VALUES ('a\\b'), ('num'), (NULL), ('$1$1') AS t(x);

SELECT regexp_replace('100-200', '(\\d+)', 'x', 3), regexp_replace('100-200', '(\\d+)', '$1$', 3);

SELECT regexp_replace('100-200', '(\\d+)', '$2');

SELECT regexp_replace('100-200', '(\\d+)', 'x\\');

-- a pattern with Java syntax RE2 lacks (lookahead) and an empty match before a multi-byte character
SELECT regexp_replace('ab', '(?=b)', 'x'), regexp_replace('aXbX', 'X(?=b)', '_'), hex(regexp_replace('é日', '(?!a)', '-'));

SELECT regexp_replace(c, p, '-') FROM VALUES ('é日', '(?!a)'), ('abc', 'b'), ('xyz', ''), (NULL, 'a') AS t(c, p);
