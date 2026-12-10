-- PushFoldableIntoBranches into arithmetic and casts as the dialect binds them (live 3.5.10): div / pmod's divisor
-- guard over a constant divisor is the call itself (its never-taken branch dropped), and under ANSI the dialect's
-- checks that read the operand again (x % 2 checks x IS NOT NULL; an ANSI cast's NULL check) are folded in each
-- branch; a second conditional the user wrote as the other operand is not foldable, so nothing is pushed.

-- @setup
CREATE TABLE pia_t (s STRING, ts TIMESTAMP, x INT) USING parquet;

-- @setup
INSERT INTO pia_t VALUES ('a', TIMESTAMP'2020-01-01 10:00:00', 1);

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 4, 6) div 2 FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 4, 6) % 2 FROM pia_t;

SELECT pmod(if(regexp_extract(s, '(a)', 5) = '', 4, 6), 2) FROM pia_t;

SELECT CAST(if(regexp_extract(s, '(a)', 5) = '', '1', '1.0') AS INT) FROM pia_t;

SELECT year(if(regexp_extract(s, '(a)', 5) = '', TIMESTAMP'2020-01-01 10:00:00', TIMESTAMP'2020-06-01 10:00:00')) FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) * 0 FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) - if(regexp_extract(s, '(a)', 5) = '', 1, 2) FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 4L, 6L) div 2 FROM pia_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 4.0BD, 6.0BD) div 2 FROM pia_t;

SELECT (if(regexp_extract(s, '(a)', 5) = '', 4, 6) % 2) / regexp_extract(s, '(a)', 5) FROM pia_t;

SELECT CASE WHEN regexp_extract(s, '(a)', 5) = '' THEN 4 WHEN x > 5 THEN 8 ELSE 6 END % 2 FROM pia_t;
