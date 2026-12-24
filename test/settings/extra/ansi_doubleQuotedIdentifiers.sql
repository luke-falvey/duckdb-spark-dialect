-- double-quoted text is an identifier (with ANSI mode) or a string: select items, function arguments, expressions,
-- WHERE and GROUP BY, case-insensitive resolution; single-quoted literals stay strings; a qualifier written in double
-- quotes; without ANSI mode the setting has no effect

SELECT count("a"), max("a") FROM VALUES (1), (2) t(a);

SELECT "a" + 1, upper("s") FROM VALUES (1, 'x') t(a, s);

SELECT s FROM VALUES ('x'), ('s') t(s) WHERE "s" = 's';

SELECT "a", count(*) FROM VALUES (1), (1) t(a) GROUP BY "a";

SELECT "A", 'a' FROM VALUES (1) t(a);

SELECT "t"."a" FROM VALUES (1) t(a);

SELECT t."a", "t".a FROM VALUES (1) t(a);

SELECT "t".* FROM VALUES (1, 2) t(a, b);

SELECT "x"."a" + 1 FROM VALUES (1) x(a) WHERE "x"."a" > 0;

-- a SET value is kept as written
SET dq.value = x."y";

SET dq.value;

-- @set spark.sql.ansi.enabled=false
SELECT "a" FROM VALUES (1) t(a);
