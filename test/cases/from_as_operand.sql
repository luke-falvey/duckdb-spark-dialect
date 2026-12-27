-- A column named from as an operand, before FROM and after IS DISTINCT FROM.

-- @setup
CREATE OR REPLACE TEMP VIEW frv AS SELECT 5 from, 6 b, true c;

SELECT b AS from FROM frv;

SELECT b > from FROM frv;

SELECT c AND from > 1 FROM frv;

SELECT c OR from = 5 FROM frv;

SELECT b IN (from) FROM frv;

SELECT b BETWEEN from AND 9 FROM frv;

SELECT b DIV from FROM frv;

SELECT string(b) LIKE from FROM frv;

SELECT CASE WHEN from = 5 THEN from ELSE from END FROM frv;

SELECT b IS DISTINCT FROM from FROM frv;

SELECT b IS NOT DISTINCT FROM from FROM frv;

SELECT b from FROM frv;

SELECT b where, from FROM frv;

SELECT from, from from FROM frv;

SELECT b AS where FROM frv;

SELECT b AS where, from FROM frv;

SELECT c and FROM frv;

SELECT DISTINCT from FROM frv;

SELECT DISTINCT b where FROM frv;

SELECT b as FROM frv;

SELECT b div FROM frv;

SELECT b like FROM frv;

SELECT b having FROM frv from;

SELECT b where FROM frv WHERE from = 5;

SELECT b limit FROM frv LIMIT 1;

SELECT b IS DISTINCT FROM b FROM frv;

SELECT b IS DISTINCT FROM limit FROM VALUES (1, 2) t(b, limit);

SELECT b IS NOT DISTINCT FROM where where FROM VALUES (1, 2) t(b, where);

SELECT b DIV limit FROM VALUES (1, 2) t(b, limit);

SELECT b FROM frv WHERE b IS DISTINCT FROM from;

SELECT b FROM frv WHERE b IS NOT DISTINCT FROM from OR b DIV from = 1;

SELECT from IS DISTINCT FROM from FROM frv;

SELECT is DISTINCT FROM VALUES (1) t(is);

SELECT DISTINCT from FROM frv ORDER BY from;
