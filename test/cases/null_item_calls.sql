-- @matrix spark.sql.ansi.enabled=false,true
-- An ANSI out-of-range item of array(...) is NULL and not nullable to Spark, and so is a call over it that is as nullable
-- as its arguments: count(upper(array(vc)[2])) counts every row and coalesce(upper(array(vc)[2]), g) is NULL

-- @setup
CREATE TABLE nit (id INT, k INT, s STRING, vc STRING, g STRING, d DATE, bi BIGINT) USING parquet;

-- @setup
INSERT INTO nit VALUES (1, 1, 'a', 'x', 'g1', DATE'2020-01-01', 5), (2, NULL, NULL, NULL, 'g2', NULL, NULL), (3, 2, 'b', 'y', NULL, DATE'2021-02-03', 7);

SELECT coalesce(upper(array(vc)[2]), g), coalesce(lower(array(vc)[2]), g), coalesce(length(array(vc)[2]), id), coalesce(trim(array(vc)[2]), g), coalesce(concat(array(vc)[2], 'x'), g) FROM nit;

SELECT coalesce(array(vc)[2] || g, g), coalesce(reverse(array(vc)[2]), g), coalesce(substr(array(vc)[2], 1, 2), g), coalesce(ascii(array(vc)[2]), id), coalesce(array(vc)[2] LIKE 'a%', true) FROM nit;

SELECT coalesce(year(array(d)[2]), id), coalesce(month(array(d)[2]), id), coalesce(date_add(array(d)[2], 1), d), coalesce(datediff(array(d)[2], DATE'2020-01-01'), id), coalesce(to_date(array(vc)[2]), d) FROM nit;

SELECT count(upper(array(vc)[2])), count(lower(array(vc)[2])), count(length(array(vc)[2])), count(trim(array(vc)[2])), count(concat(array(vc)[2], 'x')), count(array(vc)[2] || g) FROM nit;

SELECT count(reverse(array(vc)[2])), count(substr(array(vc)[2], 1, 2)), count(ascii(array(vc)[2])), count(array(vc)[2] LIKE 'a%'), count(year(array(d)[2])), count(date_add(array(d)[2], 1)) FROM nit;

SELECT count(ltrim(array(vc)[2])), count(rtrim(array(vc)[2])), count(initcap(array(vc)[2])), count(repeat(array(vc)[2], 2)), count(replace(array(vc)[2], 'a', 'b')), count(translate(array(vc)[2], 'a', 'b')), count(lpad(array(vc)[2], 5, 'x')), count(rpad(array(vc)[2], 5, 'x')) FROM nit;

SELECT count(instr(array(vc)[2], 'a')), count(locate('a', array(vc)[2])), count(left(array(vc)[2], 1)), count(right(array(vc)[2], 1)), count(split(array(vc)[2], 'a')), count(levenshtein(array(vc)[2], 'a')), count(soundex(array(vc)[2])), count(base64(array(vc)[2])) FROM nit;

SELECT count(md5(array(vc)[2])), count(sha1(array(vc)[2])), count(sha2(array(vc)[2], 256)), count(crc32(array(vc)[2])), count(hex(array(vc)[2])), count(unhex(array(vc)[2])), count(octet_length(array(vc)[2])), count(bit_length(array(vc)[2])), count(char_length(array(vc)[2])) FROM nit;

SELECT count(regexp_replace(array(vc)[2], 'a', 'b')), count(regexp_extract(array(vc)[2], 'a', 0)), count(array(vc)[2] RLIKE 'a'), count(startswith(array(vc)[2], 'a')), count(endswith(array(vc)[2], 'a')), count(contains(array(vc)[2], 'a')), count(substring_index(array(vc)[2], 'a', 1)), count(find_in_set(array(vc)[2], 'a')) FROM nit;

SELECT count(month(array(d)[2])), count(day(array(d)[2])), count(dayofweek(array(d)[2])), count(dayofyear(array(d)[2])), count(quarter(array(d)[2])), count(weekofyear(array(d)[2])), count(last_day(array(d)[2])), count(date_sub(array(d)[2], 1)), count(datediff(array(d)[2], d)), count(add_months(array(d)[2], 1)) FROM nit;

SELECT count(datediff(array(d)[2], DATE'2020-01-01')), count(date_format(array(d)[2], 'yyyy')), count(to_date(array(vc)[2])), count(trunc(array(d)[2], 'MM')), count(date_trunc('MM', array(d)[2])), count(weekday(array(d)[2])), count(hour(array(d)[2])), count(extract(YEAR FROM array(d)[2])), count(next_day(array(d)[2], 'MO')) FROM nit;

SELECT coalesce(array(2, bi)[5], id) FROM nit;

SELECT count(array(2, bi)[5] + (SELECT 1)) FROM nit;

SELECT coalesce(upper(lower(array(vc)[2])), g), coalesce(upper(array(vc)[2] || 'a'), g), coalesce(upper(array(vc)[2] || vc), g), coalesce(length(upper(array(vc)[2])) + 1, id), coalesce(concat(vc, array(vc)[2]), g) FROM nit;

SELECT upper(array(vc)[2]) IS NULL, upper(array(vc)[2]) IS NOT NULL, year(array(d)[2]) IS NULL, length(array(vc)[2]) IS NULL, isnull(array(vc)[2] || 'a') FROM nit;

SELECT nvl(upper(array(vc)[2]), g), ifnull(year(array(d)[2]), id), nvl2(upper(array(vc)[2]), 1, 2), CASE WHEN upper(array(vc)[2]) IS NULL THEN 1 ELSE 2 END FROM nit;

SELECT upper(array(vc)[2]), year(array(d)[2]), length(array(vc)[2]), array(vc)[2] || g FROM nit;

SELECT count(abs(array(k)[2])), count(-array(k)[2]), count(array(k)[2] * 2), count(array(k)[2] > 1), count(array(k)[2] IN (1, 2)), count(NOT (array(k)[2] > 1)), count(round(array(k)[2] + 0.5D)), count(floor(array(k)[2] + 0.5D)), count(sqrt(array(k)[2])), count(array(k)[2] / 2), count(array(k)[2] % 2) FROM nit;

SELECT count(concat_ws(array(vc)[2], 'a', 'b')), count(char(array(k)[2])), count(greatest(array(k)[2], 1)), count(sin(array(k)[2])), count(power(array(k)[2], 2)), count(bin(array(k)[2])), count(shiftleft(array(k)[2], 1)), count(sign(array(k)[2])), count(exp(array(k)[2])) FROM nit;
