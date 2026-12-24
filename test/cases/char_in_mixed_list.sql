-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- ApplyCharTypePadding pads the items of `<CHAR column> IN (...)` only when every item is foldable (In of literals:
-- each string padded to the longest length); a list with a non-foldable item is left alone, so a foldable item there
-- (lcase('é'), a literal) is compared unpadded with the padded column (local tables seed 9177, live 3.5.10)

-- @setup
CREATE TABLE cim (id INT, ch CHAR(5), vc STRING) USING parquet;

-- @setup
INSERT INTO cim VALUES (1, 'é', 'x'), (2, 'ab', 'ab'), (3, NULL, 'y'), (4, 'abcde', 'abcde');

-- all foldable: padded
SELECT id, ch IN ('é', 'zz') AS a, ch NOT IN ('é', 'zz') AS b, ch IN (lcase('É'), 'zz') AS c, ch IN (lcase('é')) AS d, ch IN ('ab', concat('ab', '')) AS e FROM cim ORDER BY id;

-- a non-foldable item: nothing padded
SELECT id, ch IN (vc, 'é') AS a, ch NOT IN (vc, lcase('é')) AS b, ch IN (vc, 'ab') AS c, ch IN (upper(vc), 'ab   ') AS d, ch IN (vc) AS e FROM cim ORDER BY id;

-- the seed's shape
SELECT id, ch NOT IN (concat(vc, '1'), CASE WHEN id > 9 THEN vc END, nvl(rpad(vc, 2, vc), 'q'), lcase('é')) AS a FROM cim ORDER BY id;

-- comparisons with a foldable call: padded
SELECT id, ch = lcase('é') AS a, ch <> lcase('é') AS b, ch = 'ab' AS c, ch = vc AS d, ch < lcase('b') AS e FROM cim ORDER BY id;

-- a longer literal pads the column (all foldable), a NULL item
SELECT id, ch IN ('abcde ', 'x') AS a, ch IN (NULL, 'ab') AS b, ch IN (vc, NULL, 'ab') AS c, ch IN ('abcdef', vc) AS d FROM cim ORDER BY id;

-- NULL items: typed (the zip) and untyped (the value cast)
SELECT id, ch IN (NULL, 'ab') AS a, ch IN ('ab', NULL) AS b, ch IN (CAST(NULL AS STRING), 'ab') AS c, ch IN ('ab', CAST(NULL AS STRING)) AS d FROM cim ORDER BY id;

SELECT id, ch IN ('ab', CAST(NULL AS STRING), 'abcdef') AS a, ch IN (CAST(NULL AS STRING), 'abcde', 'é') AS b, ch NOT IN (CAST(NULL AS STRING), 'x') AS c FROM cim ORDER BY id;

-- an item of another type
SELECT id, ch IN ('ab', 1) AS a, ch IN (1, 'é') AS b, ch NOT IN ('ab', 2.5) AS c FROM cim ORDER BY id;

-- an IN the dialect evaluates in order (an item that can raise): the column is compared as in the In
SELECT id, ch NOT IN (nvl(rpad(vc, 2, vc), 'q'), lcase('é')) AS a, ch IN (rpad(vc, 2, vc), 'ab') AS b, ch IN (CASE WHEN id > 9 THEN vc END, 'é') AS c FROM cim ORDER BY id;
