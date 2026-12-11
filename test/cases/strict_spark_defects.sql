-- @matrix spark.sql.ansi.enabled=false,true
-- Spark 3.5.10 defects that spark_strict reproduces (decision D7, emulated_defects.md): the boundaries of each trigger,
-- with Spark goldens.

-- aes_decrypt: a GCM input under 12 bytes and a CBC input under 16 bytes raise an unclassified JDK exception
SELECT aes_decrypt(X'0102', '0000111122223333');

SELECT aes_decrypt(X'0102', '0000111122223333', 'CBC');

SELECT aes_decrypt(X'000102030405060708090A0B0C0D0E0F', '0000111122223333', 'CBC');

-- classed: GCM between 12 and 27 bytes, ECB, a bad key length
SELECT aes_decrypt(X'000102030405060708090A0B0C0D', '0000111122223333');

SELECT aes_decrypt(X'0102', '0000111122223333', 'ECB');

SELECT aes_decrypt(X'0102', '0000');

-- get: integral or NULL ordinal over a value that is no array; a non-integral ordinal is a type mismatch first
SELECT get(named_struct('a', 1), 0);

SELECT get(1, NULL);

SELECT get(1, 'x');

-- schema_of_json / schema_of_csv: a foldable non-string, a NULL, a column
SELECT schema_of_json(1 + 1);

SELECT schema_of_csv(DATE '2024-01-01');

SELECT schema_of_json(CAST(NULL AS INT));

SELECT schema_of_json(x) FROM VALUES (1) AS t(x);

-- range(...) reaching a RuntimeReplaceable function; a short-circuited one is evaluated
SELECT * FROM range(try_add(1, 2));

SELECT * FROM range(coalesce(3, nvl(1, 2)));

-- to_timestamp with a numeric value and a format; to_date casts the number to a string
SELECT to_timestamp(CAST(NULL AS INT), 'yyyy');

SELECT to_date(20240305, 'yyyyMMdd');

-- a generator over a window function: lag in it, or an ORDER BY above it, keeps another error
SELECT explode(array(row_number() OVER (ORDER BY x))) FROM VALUES (1) AS t(x);

SELECT explode(array(lag(x) OVER (ORDER BY x))) FROM VALUES (1) AS t(x);

-- element_at / try_element_at with the index -2147483648: abs(Int.MinValue) skips the bounds check, an unclassified
-- ArrayIndexOutOfBoundsException (at analysis for a literal array, when the query runs otherwise); other indexes keep
-- their outcome
SELECT element_at(array(1, 2, 3), -2147483648);

SELECT try_element_at(array(1, 2, 3), -2147483648);

SELECT element_at(a, x) FROM VALUES (array(1, 2, 3), -2147483648), (array(4), 1) AS t(a, x);

SELECT try_element_at(array(1, 2, 3), x) FROM VALUES (-2147483648), (2) AS t(x);

SELECT element_at(array(1, 2, 3), -2147483647), try_element_at(array(1, 2, 3), -4);

SELECT element_at(map(1, 'a'), -2147483648);
