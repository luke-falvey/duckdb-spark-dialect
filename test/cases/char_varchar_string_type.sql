-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- A CHAR(n) / VARCHAR(n) table column is a string in an expression (Spark's CharVarcharUtils: the length is the
-- attribute's metadata, used only for the write-side length check and the read-side CHAR padding). Its common type
-- with another string is STRING: no length check and no padding of the other operand. A CHAR column compared with a
-- foldable string pads the shorter side to the longer length (ApplyCharTypePadding: a shorter literal is padded, a
-- longer one pads the column; IN pads to the longest); a VARCHAR column is never padded. Writing the result back to a
-- CHAR / VARCHAR column still checks the length. The fuzz tables as parquet tables found the gaps (seeds 9164 / 9165).

-- @setup
CREATE TABLE cvs (id INT, ch CHAR(5), c7 CHAR(7), vc VARCHAR(5), s STRING, s2 STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO cvs VALUES (1, 'ab', 'ab', 'xy', 'long string', 'a', true), (2, NULL, NULL, NULL, 'q', 'b', false), (3, 'abcde', 'abcde', '', NULL, NULL, NULL), (4, 'a b', 'a b', 'a b', 'a b', 'z', true);

-- @setup
CREATE TABLE cvs_out (v VARCHAR(5), c CHAR(5)) USING parquet;

-- ===== the common type is STRING =====
SELECT id, coalesce(vc, s), nvl(ch, s), ifnull(vc, s2) FROM cvs ORDER BY id;

SELECT id, greatest(vc, s), least(ch, s) FROM cvs ORDER BY id;

SELECT id, CASE WHEN b THEN s ELSE ch END, if(b, vc, s) FROM cvs ORDER BY id;

SELECT vc FROM cvs UNION ALL SELECT s FROM cvs;

SELECT s FROM cvs EXCEPT SELECT vc FROM cvs;

SELECT ch FROM cvs UNION SELECT s FROM cvs;

SELECT id, array(s2, ch), array(ch), array(vc, s) FROM cvs ORDER BY id;

SELECT id, coalesce(array(ch), array('a')), concat(array(ch), array(s)) FROM cvs ORDER BY id;

SELECT id, array_join(array('', vc), ', ') AS j1, array_join(array(ch), '-') AS j2 FROM cvs ORDER BY id;

SELECT id, CASE WHEN b THEN array('a', 'b') ELSE array(s2, ch) END FROM cvs ORDER BY id;

SELECT id, array_remove(array('a', 'b'), if(true, s, ch)), array_contains(array('a', 'b'), ch), array_position(array(s2, 'ab   '), ch) FROM cvs ORDER BY id;

SELECT id, map(ch, id), map(vc, s) FROM cvs WHERE ch IS NOT NULL AND vc IS NOT NULL ORDER BY id;

SELECT id, length(coalesce(ch, s)), typeof(coalesce(vc, s)), ch || '|', concat(ch, s) FROM cvs ORDER BY id;

-- ===== comparisons with literals =====
SELECT id, ch = 'ab', ch = 'ab   ', ch = 'abcdefg', ch < 'abcdefg', 'ab' = ch FROM cvs ORDER BY id;

SELECT id, ch IN ('ab', 'abcdefgh'), ch IN ('a b'), ch NOT IN ('xx', NULL), ch IN (NULL) FROM cvs ORDER BY id;

SELECT id, vc = 'xy', vc = 'xy ', vc = '2024-02-29', vc IN ('xy', 'abcdefgh') FROM cvs ORDER BY id;

SELECT id, CASE '2024-02-29' WHEN vc THEN 1 ELSE 0 END, CASE ch WHEN 'ab' THEN 1 WHEN 'abcdefg' THEN 2 ELSE 0 END FROM cvs ORDER BY id;

SELECT id FROM cvs WHERE ch = 'ab' ORDER BY id;

SELECT id FROM cvs WHERE ch = 'abcdefgh' OR vc = 'abcdefgh' ORDER BY id;

-- ===== column with column =====
SELECT id, ch = c7, c7 = ch, ch < c7, ch = vc, vc = ch, ch = s, ch IN (c7) FROM cvs ORDER BY id;

SELECT a.id, b.id FROM cvs a JOIN cvs b ON a.ch = b.c7 ORDER BY 1, 2;

-- ===== written back to a CHAR / VARCHAR column: still length-checked =====
-- @setup
INSERT INTO cvs_out SELECT coalesce(vc, s2), coalesce(ch, s2) FROM cvs WHERE id <> 1;

SELECT v, c, length(c) FROM cvs_out ORDER BY v;

INSERT INTO cvs_out SELECT coalesce(vc, s), ch FROM cvs WHERE id = 2;

INSERT INTO cvs_out SELECT vc, coalesce(s, ch) FROM cvs WHERE id = 1;

SELECT CAST(coalesce(vc, s) AS VARCHAR(3)) FROM cvs WHERE id = 2;

-- ===== an IN subquery is not padded (ApplyCharTypePadding matches In and comparisons, not InSubquery) =====
SELECT id, ch IN (SELECT c7 FROM cvs WHERE c7 IS NOT NULL) FROM cvs ORDER BY id;

SELECT id FROM cvs WHERE ch NOT IN (SELECT c7 FROM cvs WHERE c7 IS NOT NULL) ORDER BY id;

SELECT id FROM cvs a WHERE a.ch IN (SELECT b.c7 FROM cvs b WHERE b.id = a.id) ORDER BY id;

SELECT id FROM cvs a WHERE EXISTS (SELECT 1 FROM cvs b WHERE b.c7 = a.ch) ORDER BY id;

-- ===== a constant is checked on the driver (ConstantFolding), unwrapped, even over an empty table =====
INSERT INTO cvs_out SELECT 'abcdefgh', 'x' FROM cvs;

INSERT INTO cvs_out SELECT 'ok', 'abcdefgh' FROM cvs WHERE false;

INSERT INTO cvs_out SELECT upper(s2) || 'abcdefgh', 'x' FROM cvs WHERE id = 1;

INSERT INTO cvs_out VALUES ('abcdefgh', 'x');

-- ===== set operations: Spark moves the write check into each UNION ALL branch (PushProjectionThroughUnion) and onto the
-- left side of an INTERSECT / EXCEPT, so a constant branch raises unwrapped, even a branch that reads no row; a UNION's
-- Distinct keeps it above, and a column still fails in the write task =====
INSERT INTO cvs_out SELECT s2, 'x' FROM cvs UNION ALL SELECT 'abcdefgh', 'x';

INSERT INTO cvs_out SELECT 'abcdefgh', 'x' FROM cvs WHERE false UNION ALL SELECT 'ok', 'x';

INSERT INTO cvs_out SELECT * FROM (SELECT s2 AS v, 'x' AS c FROM cvs WHERE id = 1 UNION ALL SELECT 'ok', 'abcdefgh' FROM cvs WHERE false) WHERE v <> 'q';

INSERT INTO cvs_out SELECT 'abcdefgh', 'x' FROM cvs EXCEPT SELECT s2, 'x' FROM cvs;

INSERT INTO cvs_out SELECT 'ok', 'abcdefgh' FROM cvs WHERE false INTERSECT SELECT s2, 'x' FROM cvs;

INSERT INTO cvs_out SELECT s2, 'x' FROM cvs WHERE id = 1 UNION SELECT 'abcdefgh', 'x';

INSERT INTO cvs_out SELECT upper(s), 'x' FROM cvs UNION ALL SELECT 'ok', 'x';

-- @setup
INSERT INTO cvs_out SELECT s2, 'u' FROM cvs WHERE id = 1 UNION ALL SELECT 'abcde', 'u' FROM cvs WHERE false UNION ALL SELECT 'uv', 'u';

SELECT v, c FROM cvs_out WHERE c = 'u' ORDER BY v;

-- ===== only a CHAR attribute is padded: ApplyCharTypePadding runs in the analyzer, before SimplifyConditionals, so a
-- CASE / if over CHAR columns (even one whose branches are all the column, or WHEN true) is compared as it is (tables
-- fixture seed 9168) =====
SELECT id, 'ab' = ch, 'ab' = CASE WHEN true THEN ch ELSE ch END, CASE s2 WHEN vc THEN ch ELSE ch END = 'ab', 'ab' = if(b, ch, ch), CASE 'ab' WHEN CASE s2 WHEN vc THEN ch ELSE ch END THEN 1 ELSE 0 END FROM cvs ORDER BY id;

SELECT id, ch = c7, CASE WHEN true THEN ch END = c7, ch = CASE WHEN true THEN c7 END, 'ab' IN (CASE WHEN true THEN ch END) FROM cvs ORDER BY id;

SELECT id, CASE WHEN CASE 'ab' WHEN CASE s2 WHEN vc THEN ch ELSE ch END THEN NULL ELSE b END THEN 1 ELSE 2 END AS c0 FROM cvs ORDER BY c0 NULLS FIRST, id;

SELECT x = 'ab', length(x) FROM (SELECT CASE WHEN b THEN ch ELSE ch END AS x FROM cvs) ORDER BY 1, 2;

SELECT m = 'abcde', m = 'ab', length(m) FROM (SELECT max(ch) AS m FROM cvs);

SELECT x = 'ab' FROM (SELECT y AS x FROM (SELECT CASE WHEN b THEN ch END AS y FROM cvs WHERE id = 1));

-- ===== a CHAR column as a map key: CaseKeyWhen (SimplifyExtractValueOps) is built by the optimizer, after
-- ApplyCharTypePadding, so the key is compared as it is read (padded) and the lookup key unpadded (local tables fuzz
-- seed 9172) =====
SELECT id, map(ch, 0)['ab'], map(ch, 0)['ab   '], map(ch, 0)['abcde'], map(ch, 0, 'q', 1)['q'], map(vc, 0)['xy'] FROM cvs ORDER BY id;

SELECT min(map(ch, 0)['ab']), min(map(ch, 0)['ab   ']), count(map(ch, 1)['ab']) FROM cvs;

SELECT ch, map(ch, 0)['ab'] FROM cvs GROUP BY ch ORDER BY ch;

SELECT id, map('ab', 0)[ch], map('ab   ', 0)[ch], map('abcde', 1)[ch] FROM cvs ORDER BY id;
