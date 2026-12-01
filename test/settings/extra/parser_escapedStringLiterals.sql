-- string literals as written (no unescaping) or unescaped: quote and backslash escapes, raw literals (r'...' keeps
-- its opening quote when the setting is on: Spark drops the token's first and last character), adjacent literals,
-- octal / unicode / unknown escapes, LIKE and RLIKE patterns, regexp_* and split, literals in VALUES and nested in
-- calls; a literal without a backslash is the negative control

SELECT 'it\'s', "a\"b", 'a\\b', length('\\');

SELECT r'a\nb', R"c\td", 'a' 'b\n';

SELECT '\101', '%\_', '\x', 'a\\';

SELECT 'a_b' LIKE 'a\_b', 'axb' LIKE 'a\_b', 'a%b' LIKE 'a\%b';

SELECT 'a.b' RLIKE 'a\\.b', 'axb' RLIKE 'a\\.b', 'a1' RLIKE '\\d', 'a\\d' RLIKE '\\d';

SELECT regexp_replace('a.b', '\\.', '-'), split('a.b.c', '\\.'), regexp_extract('ab12', '(\\d+)', 1);

SELECT x, length(x) FROM VALUES ('a\tb'), ('c') t(x) ORDER BY x;

SELECT concat('\n', x), upper('\t' || x) FROM VALUES ('y') t(x);

SELECT 'plain', length('abc'), DATE '2020-01-01', X'0A';
