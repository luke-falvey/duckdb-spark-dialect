-- A function whose input bounds are unknown reports unknown bounds, not an empty range: date_add / dateadd of a DATE
-- read from a string, and ANSI + / * of a try_cast, merged by a CASE with a constant, sized DuckDB's perfect hash
-- aggregate to the constant alone and raised "Perfect hash aggregate: aggregate group N exceeded total groups N"
-- (differential seed 9161: count(DISTINCT if(b, dateadd(s, 3), DATE '2024-02-29'))).

-- @setup
CREATE TABLE ubs (b BOOLEAN, s STRING) USING parquet;

-- @setup
INSERT INTO ubs VALUES (true, '2024-01-01'), (true, '2024-01-02'), (false, 'x'), (true, NULL), (true, '2024-03-01'),
  (true, '7'), (true, '30');

SELECT count(DISTINCT if(b, dateadd(s, 3), DATE '2024-02-29')) FROM ubs;

SELECT count(DISTINCT coalesce(date_add(to_date(s), 3), DATE '2024-02-29')), count(DISTINCT if(b, date_sub(to_date(s), 3), DATE '2024-02-29'))
FROM ubs;

SELECT if(b, dateadd(s, 3), DATE '2024-02-29') AS d, count(*) FROM ubs GROUP BY 1;

-- @set spark.sql.ansi.enabled=true
SELECT count(DISTINCT if(b, try_cast(s AS INT) + 1, 5)), count(DISTINCT if(b, try_cast(s AS INT) * 2, 5)) FROM ubs;

-- @set spark.sql.ansi.enabled=true
SELECT if(b, try_cast(s AS INT) - 1, 5) AS v, count(*) FROM ubs GROUP BY 1;

-- the overflow early return: the bounds of x + 1 / x * 2 do not fit a BIGINT (x holds its maximum on a row the CASE
-- does not evaluate), and the result is unknown there too (engine review of the seed 9161 fix)
-- @setup
CREATE TABLE ubo (b BOOLEAN, x BIGINT) USING parquet;

-- @setup
INSERT INTO ubo VALUES (true, 1), (true, 2), (false, 9223372036854775807), (true, NULL);

-- @set spark.sql.ansi.enabled=true
SELECT count(DISTINCT if(b, x + 1, 5)), count(DISTINCT if(b, x * 2, 5)) FROM ubo;
