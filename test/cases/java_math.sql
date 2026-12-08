-- @exact
-- java.lang.StrictMath (fdlibm) results Spark 3.5 computes on Java 17: inputs where the C library is an ulp away
-- (asin ... hypot through java.lang.Math, which delegates to StrictMath; exp / ln / log10 / log2 / pow / asinh / acosh /
-- atanh called as StrictMath by Spark). sin / cos / tan are HotSpot intrinsics and not checked here.

SELECT asin(-0.9166842877688379D) AS asin0, asin(-0.914291548737808D) AS asin1, asin(0.7529004587940793D) AS asin2;

SELECT acos(-0.48690701959034155D) AS acos0, acos(-0.7796716291858532D) AS acos1, acos(0.49811285356486024D) AS acos2;

SELECT atan(-0.7811858456807359D) AS atan0, atan(0.6555245259976714D) AS atan1, atan(-0.6751011209935742D) AS atan2;

SELECT sinh(-1.061803966396767D) AS sinh0, sinh(-0.024525455786154948D) AS sinh1, sinh(0.30476402110760303D) AS sinh2;

SELECT cosh(0.47360591851393186D) AS cosh0, cosh(-0.9999480739504549D) AS cosh1, cosh(0.93382610899445D) AS cosh2;

SELECT tanh(-0.14480257507196836D) AS tanh0, tanh(0.10922224517275625D) AS tanh1, tanh(-0.5189581742745395D) AS tanh2;

SELECT exp(-0.18407027488268302D) AS exp0, exp(0.47059608217064386D) AS exp1, exp(-0.47761369901416617D) AS exp2;

SELECT expm1(0.30476402110760303D) AS expm10, expm1(0.32314306570442697D) AS expm11, expm1(-0.2790359075787979D) AS expm12;

SELECT ln(0.8745015324021987D) AS ln0, ln(0.6555245259976714D) AS ln1, ln(0.8365315142264311D) AS ln2;

SELECT log10(0.8745015324021987D) AS log100, log10(0.6555245259976714D) AS log101, log10(0.3161654369222626D) AS log102;

SELECT log1p(-0.25844480157712635D) AS log1p0, log1p(0.2756934022305D) AS log1p1, log1p(0.47855657403542695D) AS log1p2;

SELECT hypot(3.1659363337135015e-07D, 8.283593097066921D) AS hypot0, hypot(0.525170817359637D, -0.16776331214455276D) AS hypot1, hypot(-3.183552893303042D, -0.0008632520816513622D) AS hypot2;

SELECT pow(0.7945542854842094D, 4.163543155535944D) AS pow0, pow(0.7816200061784653D, -6.974226145521401D) AS pow1, pow(0.33359963829459294D, -9.81521378649117D) AS pow2;

SELECT atan2(-0.0002455782353977968D, 0.00012416217879499124D) AS atan20, atan2(0.19471854237963493D, 4.965748489098061D) AS atan21, atan2(3.890629301667642e-66D, -3.505994591178788e-175D) AS atan22;

-- 3b / 2c reductions: ln(3), power(10D, 42), log2 = log(x) / log(2), hypot over log2
SELECT ln(3) AS a, power(10D, 42) AS b, log2(100D) AS c, hypot(log2(100D), 3.14159D) AS d, hypot(log2(5D), 12.56636D) AS e, log(2, 10) AS f, log(10, 1000) AS g;

SELECT asinh(0.5D) AS a, asinh(-1.0E300D) AS b, acosh(1.5D) AS c, acosh(1.0E300D) AS d, atanh(0.5D) AS e, atanh(-0.3D) AS f, e() AS g, exp(1D) AS h;

SELECT CAST(expm1(exp(bi)) AS STRING) AS r FROM VALUES (1L), (2L), (3L), (-1L) AS t(bi);

SELECT pow(1D, CAST('NaN' AS DOUBLE)) AS a, pow(-1D, CAST('Infinity' AS DOUBLE)) AS b, pow(-8D, 1D / 3) AS c, pow(0D, -1D) AS d, pow(-0D, -3D) AS e, pow(2D, 1024D) AS f, pow(2D, -1075D) AS g;

-- 3b seed 9001: a DOUBLE -> FLOAT cast is Java's (float) d: out of range is +-Infinity in every mode
SELECT CAST(3.4028235E39D AS FLOAT) AS a, CAST(-1e300D AS FLOAT) AS b, CAST(1e-300D AS FLOAT) AS c, CAST(try_divide(CAST(3.4028235E38 AS FLOAT), 0.1D) AS FLOAT) AS d, CAST('1e40' AS FLOAT) AS e;
