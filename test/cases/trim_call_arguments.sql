-- trim / ltrim / rtrim called with two arguments take the characters first: trim(trimStr, str) (Spark's StringTrim*
-- builders), unlike DuckDB's trim(string, characters); the TRIM(... FROM ...) forms and btrim(str, trimStr) keep
-- their own order. Names are StringTrim's sql: TRIM(BOTH|LEADING|TRAILING trimStr FROM str).

SELECT trim('a', 'aba'), ltrim('a', 'aba'), rtrim('a', 'aba'), trim('ab', 'abxba'), ltrim('xy', 'xyxzyx'), rtrim('xy', 'zyxyx');

SELECT trim(NULL, 'aba'), trim('a', NULL), ltrim(NULL, 'aba'), rtrim('a', NULL), trim('', 'aba'), ltrim('', ' a '), trim('é', 'éaé');

SELECT TRIM(BOTH 'a' FROM 'aba'), TRIM(LEADING 'a' FROM 'aba'), TRIM(TRAILING 'a' FROM 'aba'), TRIM('a' FROM 'aba'),
       TRIM(BOTH FROM '  x '), btrim('aba', 'a'), trim('  x  '), ltrim('  x  '), rtrim('  x  ');

SELECT t, s, trim(t, s), ltrim(t, s), rtrim(t, s), trim(s, t), TRIM(BOTH t FROM s)
FROM VALUES ('a', 'aab'), ('b', 'bab'), ('ab', 'abba'), (NULL, 'x'), ('x', NULL), ('', 'y') AS v(t, s);

SELECT upper(trim('a', 'abca')), length(ltrim('xy', 'xyxyz')), trim(concat('a', 'b'), 'abcab');
