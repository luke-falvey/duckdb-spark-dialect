-- A FLOAT as text (live Spark 3.5.10 on JDK 17). Float.toString (JDK <= 18's FloatingDecimal, so 2.14748365E9, not the
-- shortest 2.1474836E9) for CAST / string / concat / to_json / to_csv / %s; java.util.Formatter widens a FLOAT to DOUBLE
-- first for %f / %e / %g (2147483648.0, 340282346638528860000000000000000000000.0, 1.401298e-45).

-- @setup
CREATE TABLE flt (k INT, f FLOAT) USING parquet;

-- @setup
INSERT INTO flt VALUES (1, CAST(2147483647 AS FLOAT)), (2, 0.1F), (3, 1.0E-5F), (4, 123456.7F), (5, CAST(3.4028234E38D AS FLOAT)), (6, CAST(1.4E-45D AS FLOAT)), (7, 100.0F), (8, 1.0E7F), (9, 9.999999E-4F), (10, -0.0F), (11, 33.333332F), (12, 16777217F), (13, CAST('NaN' AS FLOAT)), (14, CAST('-Infinity' AS FLOAT)), (15, NULL);

SELECT k, CAST(f AS STRING), string(f), concat('', f) FROM flt ORDER BY k;

SELECT k, to_json(named_struct('a', f)), to_json(array(f)), to_json(map('k', f)) FROM flt ORDER BY k;

-- (not over the NULL row: Spark 3.5.10's to_csv of a struct with a NULL field over a table raises a NullPointerException)
SELECT k, to_csv(named_struct('a', f)) FROM flt WHERE f IS NOT NULL ORDER BY k;

SELECT k, format_string('%s', f), format_string('%10s|', f) FROM flt ORDER BY k;

SELECT k, printf('%.1f', f), format_string('%f', f), format_string('%10.3f', f), format_string('%,.2f', f) FROM flt ORDER BY k;

SELECT k, format_string('%e', f), format_string('%.3e', f), format_string('%E', f) FROM flt ORDER BY k;

SELECT k, format_string('%g', f), format_string('%.3g', f), format_string('%G', f) FROM flt ORDER BY k;

SELECT format_string('%.1f', CAST(2147483647 AS FLOAT)), format_string('%e', 0.1F), printf('%.20f', 0.1F);

SELECT format_string('%.1f|%.1f', CAST(i AS FLOAT), CAST(i AS DOUBLE)) FROM VALUES (2147483647), (16777217) AS t(i);
