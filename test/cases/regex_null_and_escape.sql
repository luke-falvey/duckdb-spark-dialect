-- A regexp function compiles its pattern only for a row it evaluates (after the NULL checks): an invalid pattern with
-- a NULL subject is NULL, with a subject INVALID_PARAMETER_VALUE.PATTERN when the query runs. LIKE ... ESCAPE takes
-- any single character, also one outside ASCII.

SELECT regexp_count(NULL, '[1,'), regexp_extract(NULL, '[1,'), regexp_extract(NULL, '[1,', 1), regexp_extract_all(NULL, '[1,'),
       regexp_replace(NULL, '[1,', 'x'), regexp_substr(NULL, '[1,'), regexp_instr(NULL, '[1,'), NULL RLIKE '[1,', split(NULL, '(');

SELECT regexp_count(x, '[1,'), regexp_extract(x, '('), regexp_extract_all(x, '[1,', 0), regexp_replace(x, '(', 'y'),
       regexp_substr(x, '[1,'), regexp_instr(x, '[1,'), x RLIKE '[1,'
FROM VALUES (CAST(NULL AS STRING)), (CAST(NULL AS STRING)) AS t(x);

SELECT regexp_count('a', CAST(NULL AS STRING)), regexp_replace('a', CAST(NULL AS STRING), 'x'), regexp_extract('a', CAST(NULL AS STRING));

SELECT regexp_count(x, '[1,') FROM VALUES ('a') AS t(x);

SELECT regexp_extract(x, '(', 1) FROM VALUES ('a') AS t(x);

SELECT regexp_replace(x, '(', 'y') FROM VALUES ('a') AS t(x);

SELECT regexp_substr(x, '[1,') FROM VALUES ('a') AS t(x);

SELECT regexp_instr(x, '[1,') FROM VALUES ('a') AS t(x);

SELECT 'aé_b' LIKE 'aéé%' ESCAPE 'é', 'a_b' LIKE 'aé_b' ESCAPE 'é', 'axb' LIKE 'aé_b' ESCAPE 'é', 'a\\b' LIKE 'a\\b' ESCAPE 'é',
       'a%' LIKE 'a日%' ESCAPE '日', 'A_B' ILIKE 'aé_b' ESCAPE 'é', 'a_b' NOT LIKE 'aé_b' ESCAPE 'é';

SELECT x LIKE 'aé_%' ESCAPE 'é' FROM VALUES ('a_1'), ('ab'), (NULL) AS t(x);

SELECT 'ab' LIKE 'aéb' ESCAPE 'é';

SELECT '%SystemDrive%/Users/John' ilike '/%SYSTEMDrive/%//Users%' ESCAPE '';

SELECT 'ab' LIKE 'ab' ESCAPE 'xy';

SELECT 'ab' LIKE 'ab' ESCAPE '😀';
