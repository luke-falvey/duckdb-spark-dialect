-- TypeCoercion.BooleanEquality (non-ANSI): a boolean = / <=> a numeric literal equal to 1 or 0 (by value, any numeric
-- type: 1, 1L, 1.0, 1.00, 1.0D, 0.0, -0.0) is the boolean or its negation, <=> also non-NULL; another number casts the
-- boolean to its type (0.5 = true: true does not fit DECIMAL(1,1), NULL). The fuzz finding (4b, seed 9019):
-- CASE vc WHEN s THEN NULL ELSE (0.0 == b) END was NULL where Spark has false. (Aliased: Spark names these after the
-- rewrite, (NOT b) / b, which the dialect's names do not follow yet.)

SELECT b, 0.0 == b AS c1, b = 0.0 AS c2, -0.0 = b AS c3, 0.00 = b AS c4, 0 = b AS c5, 0.0D = b AS c6, 1 = b AS c7, 1L = b AS c8,
       1.0 = b AS c9, 1.00 = b AS c10, 2 = b AS c11, 0.5 = b AS c12, 0.5D = b AS c13, 1.0000000000000000001 = b AS c14, i = b AS c15
FROM VALUES (true, 1), (false, 0), (NULL, 2), (true, 2) AS t(b, i);

SELECT b, b != 0.0 AS c1, b <> 1.0 AS c2, 0.0 <=> b AS c3, b <=> 1.0 AS c4, NOT (b <=> 0.0) AS c5, 2 <=> b AS c6, b <=> 0.5 AS c7
FROM VALUES (true), (false), (NULL) AS t(b);

SELECT id, CASE vc WHEN s THEN NULL ELSE (0.0 == b) END AS c1, CASE vc WHEN s THEN contains(s2, g) ELSE (0.0 == b) END AS c2
FROM VALUES (1, 'ab', '', true, 'x', 'y'), (2, 'a', 'a', false, 'xy', 'y'), (3, 'q', NULL, NULL, NULL, 'z') AS t(id, vc, s, b, s2, g);
