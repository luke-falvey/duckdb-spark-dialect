-- @matrix spark.sql.ansi.enabled=false,true
-- pmod's types: a NULL next to a FLOAT is a FLOAT, and a remainder shifted past the result's digits raises under ANSI

-- @setup
CREATE TABLE pmt (f FLOAT, d DOUBLE, i INT, dc DECIMAL(3,1), dn DECIMAL(3,0), b TINYINT, l BIGINT, dw DECIMAL(38,0)) USING parquet;

-- @setup
INSERT INTO pmt VALUES (1.5F, 2.5D, 3, -99.9BD, -998BD, 7Y, 9L, -99999999999999999999999999999999999998BD), (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

SELECT typeof(pmod(NULL, f)), typeof(pmod(f, NULL)), typeof(pmod(NULL, d)), typeof(pmod(NULL, i)), typeof(pmod(i, NULL)), typeof(pmod(NULL, dc)), typeof(pmod(b, NULL)), typeof(pmod(l, NULL)) FROM pmt;

SELECT pmod(NULL, f), pmod(f, NULL), pmod(NULL, d), pmod(NULL, i), pmod(i, NULL), pmod(NULL, dc) FROM pmt;

SELECT typeof(pmod(NULL, NULL));

SELECT typeof(NULL % f), typeof(f % NULL), typeof(NULL % i), typeof(NULL % dc), typeof(mod(f, NULL)), typeof(NULL + f), typeof(f * NULL), typeof(NULL / f) FROM pmt;

SELECT pmod(dc, 7), typeof(pmod(dc, 7)) FROM pmt;

SELECT pmod(dn, 999), typeof(pmod(dn, 999)) FROM pmt;

SELECT pmod(dn, 999BD), typeof(pmod(dn, 999BD)) FROM pmt;

SELECT pmod(dw, 99999999999999999999999999999999999999BD) FROM pmt;

SELECT pmod(dw, 9223372036854775807L), typeof(pmod(dw, 9223372036854775807L)) FROM pmt;

SELECT pmod(-1BD, 9), typeof(pmod(-1BD, 9)), pmod(-9BD, 10), pmod(-0.5BD, 99);

SELECT pmod(CAST(-98 AS DECIMAL(2,0)), 99), typeof(pmod(CAST(-98 AS DECIMAL(2,0)), 99));

SELECT pmod(CAST(-98 AS DECIMAL(2,0)), i), typeof(pmod(CAST(-98 AS DECIMAL(2,0)), i)) FROM pmt;

SELECT pmod(CAST(-98 AS DECIMAL(2,0)), CAST(99 AS DECIMAL(2,0)));

SELECT pmod(dc, i), pmod(dc, b), pmod(dc, l), typeof(pmod(dc, l)) FROM pmt;

SELECT pmod(i, dc), typeof(pmod(i, dc)), pmod(l, 2.5BD), pmod(-l, 2.5BD) FROM pmt;

SELECT pmod(CAST(-9.9 AS DECIMAL(2,1)), 9), pmod(CAST(-9.8 AS DECIMAL(2,1)), 9.9BD), typeof(pmod(CAST(-9.8 AS DECIMAL(2,1)), 9.9BD));

SELECT pmod(CAST(-9 AS DECIMAL(1,0)), 10), pmod(CAST(-7 AS DECIMAL(1,0)), 9), pmod(CAST(-7 AS DECIMAL(1,0)), 8), pmod(-7, CAST(9 AS DECIMAL(1,0)));
