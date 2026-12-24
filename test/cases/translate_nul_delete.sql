-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- StringTranslate.buildDict maps a character of `from` past the end of `to` to U+0000, and UTF8String.translate
-- deletes a character whose replacement is U+0000: so a U+0000 written in `to` deletes too (translate('abc', 'a',
-- chr(0)) is 'bc'), whether `to` is a constant or per row (local tables conf-fuzz seed 9176, live 3.5.10)

-- @setup
CREATE TABLE tnd (k INT, n INT, s STRING) USING parquet;

-- @setup
INSERT INTO tnd VALUES (1, 0, 'abc'), (2, 98, 'abc'), (3, 0, NULL), (4, 0, 'a\u0000b');

SELECT translate('abc', 'a', chr(0)) AS a, translate('abc', 'ab', concat(chr(0), 'x')) AS b, translate('abc', 'abc', concat('x', chr(0))) AS c;

SELECT k, translate(s, 'a', chr(n)) AS a, translate('abc', 'b', chr(n)) AS b, translate(s, 'ab', concat(chr(n), 'y')) AS c FROM tnd ORDER BY k;

-- U+0000 in `from` and in the input: an input U+0000 is matched like any other character
SELECT translate(concat('a', chr(0), 'b'), chr(0), 'z') AS a, translate(concat('a', chr(0), 'b'), concat('a', chr(0)), 'x') AS b, translate(concat('a', chr(0)), 'x', 'y') AS c;

SELECT k, translate(s, chr(0), 'z') AS a, length(translate(s, 'z', 'y')) AS b, translate(s, concat(chr(0), 'a'), chr(n)) AS c FROM tnd ORDER BY k;

-- a repeated `from` character keeps its first replacement, U+0000 included
SELECT translate('aab', 'aa', concat(chr(0), 'x')) AS a, translate('aab', 'aa', concat('x', chr(0))) AS b;
