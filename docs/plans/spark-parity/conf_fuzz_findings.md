# conf-fuzz findings (`differential.py --seed 7 --budget 20000 --conf-fuzz`)

Run on branch `work/names-corpus-fuzz-ci` (DuckDB v2.0.1, Spark 3.5 on Java 17), every batch of 100 queries under a
random assignment of the emulated semantic settings, `spark.sql.ansi.enabled` included. 20,000 queries, Spark accepted
85%. Findings: 1,621; known (test/fuzz/known_differences.toml) 249; report-only kinds (type_mismatch 652, lenient 313,
lenient_runtime 141, phase_mismatch 60) 1,166; failing 221 in 127 signatures, 61 of them under ANSI. Fixed on the branch:
the harness compared timestamps under a non-UTC session zone without converting to instants and kept fuzz views created
under another zone (differential.py), and `map_contains_key` with a NULL key. The rest is filed here by area, with the
(reduced) query and the settings that matter; replay one with
`python test/fuzz/differential.py --conf "k=v,..." --sql-file q.sql`.

| area | failing findings | signatures |
|---|---:|---:|
| datetime / interval values (interval / NTZ, time zone) | 82 | 58 |
| strict-mode type rejections (common / function types) | 33 | 5 |
| ANSI: errors Spark does not raise (pruned or folded branches, implicit casts) | 29 | 13 |
| to_char / format_number of fractions (function types, types-to-char) | 22 | 21 |
| grouping / HAVING binding | 20 | 8 |
| fixed here: map_contains_key with a NULL key (replayed) | 19 | 19 |
| other (expressions and functions) | 16 | 11 |

## datetime / interval values (interval / NTZ, time zone)

- `mismatch` (spark) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, legacy.timeParserPolicy=LEGACY, mapKeyDedupPolicy=LAST_WIN, session.timeZone=+05:30, storeAssignmentPolicy=ANSI
  `SELECT id , date_format ( dt , 'EEE MMM d yyyy' ) || si || 0 FROM t SORT BY i`
- `mismatch` (spark) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, legacy.timeParserPolicy=LEGACY, mapKeyDedupPolicy=LAST_WIN, session.timeZone=+05:30, storeAssignmentPolicy=ANSI
  `SELECT array ( a . vc || mk , date_format ( a . dt , 'EEE MMM d yyyy' ) ) FROM t a LATERAL VIEW explode ( a . m ) e mk , x`
- `mismatch` (spark) function.concatBinaryAsString=true, mapKeyDedupPolicy=LAST_WIN, session.timeZone=-08:00, storeAssignmentPolicy=LEGACY
  `SELECT g , collect_list ( CAST ( tn - INTERVAL 0 MINUTE AS STRING ) ) FROM t GROUP BY ROLLUP ( g , k )`
- `mismatch` (spark) legacy.sizeOfNull=true, mapKeyDedupPolicy=EXCEPTION
  `SELECT id, coalesce(atan2(dl, 1e10D), CAST(arrays_overlap(ai, ai) AS STRING)) AS c0, ucase((st.b || st.b)) AS c1, (CAST(tn AS STRING) || s) AS c2 FROM u WHERE arrays_overlap(ai, nvl(array_distinct(array(NULL, 1)), array()))`
- `duck_error` (spark) ansi.enabled=false, legacy.timeParserPolicy=LEGACY
  `SELECT ((-i)), g, bool_or(array_contains(CAST(NULL AS ARRAY<INT>), octet_length('1'))) AS a0 FROM u WHERE exists(array(3L, si), x -> x % 2 = 0) GROUP BY ((-i)), g HAVING sort_array(collect_list((vc || hour(tn)))) IS NOT NULL`
- `mismatch` (spark_strict) ansi.enabled=false, legacy.timeParserPolicy=LEGACY
  `SELECT DISTINCT (2147483647 IS NOT TRUE) AS c0, (timestamp_millis(quarter(dt)) - INTERVAL 1 DAY) AS c1 FROM t`
- `strict_mismatch` (spark_strict) ansi.enabled=false, legacy.timeParserPolicy=LEGACY
  `SELECT DISTINCT (2147483647 IS NOT TRUE) AS c0, (timestamp_millis(quarter(dt)) - INTERVAL 1 DAY) AS c1 FROM t`
- `mismatch` (spark) ansi.enabled=false, storeAssignmentPolicy=ANSI
  `SELECT id, (dl0 / id) AS c0, CAST(id AS BIGINT) AS c1, (bit_length(s) - (hash(k) ^ bit_length('abc'))) AS c2, dt AS c3 FROM t`

## strict-mode type rejections (common / function types)

- `strict_lenient` (spark_strict) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, mapKeyDedupPolicy=LAST_WIN, storeAssignmentPolicy=ANSI
  `SELECT CASE ( b . k | a . k ) WHEN b . st . a THEN NULL ELSE b . ts END FROM t a JOIN u b USING ( k )`
- `strict_lenient` (spark_strict) ansi.enabled=true, function.concatBinaryAsString=true, legacy.timeParserPolicy=CORRECTED
  `SELECT a . vc % true FROM t a LATERAL VIEW posexplode ( a . ai )`
- `strict_lenient` (spark_strict) legacy.timeParserPolicy=EXCEPTION, session.timeZone=+05:30
  `SELECT a . dt IS NULL FROM t a LATERAL VIEW posexplode ( a . ai ) e AS`
- `strict_lenient` (spark_strict) ansi.enabled=false, legacy.sizeOfNull=true
  `SELECT id, s2 AS c0, (i <=> ti) AS c1, xxhash64(st.b) AS c2, b AS c3 FROM u WHERE map_contains_key(map_filter(map(s, ti), (k, v) -> k = 'a'), array(NULL)[0])`
- `strict_lenient` (spark_strict) legacy.timeParserPolicy=CORRECTED, mapKeyDedupPolicy=EXCEPTION, storeAssignmentPolicy=ANSI
  `WITH c AS (SELECT id, k, g, (100 % day(date_add(dt, 5))) AS x, initcap((st.b || (s || g))) AS y FROM t) SELECT id, x AS r FROM c WHERE arrays_overlap(array_append(sort_array(array(NULL, 1), CAST(NULL AS BOOLEAN)), length(y)), array(NULL, 1)) OR id > 6`

## ANSI: errors Spark does not raise (pruned or folded branches, implicit casts)

- `duck_error` (spark) ansi.enabled=true, decimalOperations.allowPrecisionLoss=true, session.timeZone=Australia/Lord_Howe
  `SELECT bit_or ( CAST ( array ( id , 0 ) [ - 1 ] AS TINYINT ) ) FROM u GROUP BY GROUPING SETS ( g , k , ( ) )`
- `duck_error` (spark) ansi.enabled=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=CORRECTED, mapKeyDedupPolicy=LAST_WIN
  `SELECT coalesce ( bin , vc ) FROM u`
- `duck_error` (spark) ansi.enabled=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=CORRECTED, mapKeyDedupPolicy=LAST_WIN
  `SELECT regexp_extract ( NULL , 0 , - 1 ) FROM t a JOIN u b ON a . k = b . k`
- `duck_error` (spark) ansi.enabled=true, function.concatBinaryAsString=true, legacy.timeParserPolicy=CORRECTED
  `SELECT k FROM u GROUP BY k , st . b HAVING count ( CAST ( s2 AS DECIMAL ( 1 , 0 ) ) ) IS NULL`
- `duck_error` (spark) ansi.enabled=true, function.concatBinaryAsString=true, legacy.timeParserPolicy=CORRECTED
  `SELECT 0 | a . k % a . i % NULL FROM t a LATERAL VIEW OUTER explode ( a . m ) e mk , x`
- `duck_error` (spark) ansi.enabled=true, mapKeyDedupPolicy=LAST_WIN
  `SELECT g, (1), bool_and(nullif(map_contains_key(m, (vc || si)), (NOT endswith('', 'a,b')))) AS a0 FROM u GROUP BY g, (1) HAVING sort_array(collect_list(substr('', 1, 2))) IS NOT NULL`
- `duck_error` (spark) ansi.enabled=true, function.concatBinaryAsString=true, function.eltOutputAsString=true, legacy.timeParserPolicy=EXCEPTION, mapKeyDedupPolicy=EXCEPTION, storeAssignmentPolicy=ANSI
  `SELECT (levenshtein('ABC', s2)), bit_xor(size(ai)) AS a0, max(b) AS a1, min((date_from_unix_date(unix_seconds(CAST(NULL AS TIMESTAMP))) - INTERVAL 1 DAY)) AS a2 FROM u GROUP BY (levenshtein('ABC', s2)) HAVING count((if(b, CASE WHEN b THEN id WHEN true THEN i END, (st.a * si)) % st.b)) IS NOT NULL`
- `duck_error` (spark) ansi.enabled=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=LEGACY, storeAssignmentPolicy=STRICT
  `SELECT g, k, min(array(ti, octet_length('abc'))[5]) FILTER (WHERE (k <= crc32(bin))) AS a0, count(*) AS gid FROM u GROUP BY GROUPING SETS ((g), (k), ())`

## to_char / format_number of fractions (function types, types-to-char)

- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, function.concatBinaryAsString=true, function.eltOutputAsString=true, session.timeZone=Asia/Kolkata
  `SELECT g , collect_list ( to_char ( dl , '999.99' ) ) FROM t GROUP BY GROUPING SETS ( g , k , ( ) )`
- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, function.concatBinaryAsString=true, function.eltOutputAsString=true, session.timeZone=Asia/Kolkata
  `SELECT to_char ( 3.14159 , '999.99' )`
- `mismatch` (spark) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, legacy.timeParserPolicy=CORRECTED, mapKeyDedupPolicy=LAST_WIN, storeAssignmentPolicy=ANSI
  `SELECT a.id, b.id AS bid, to_char(atan2(b.dl, exp(b.st.a)), '999.99') AS c0, filter(a.ai, x -> x IS NULL) AS c1 FROM t a RIGHT JOIN u b ON a.k = b.k`
- `mismatch` (spark) legacy.timeParserPolicy=CORRECTED, storeAssignmentPolicy=ANSI
  `SELECT (to_char(dl, '999.99') || CASE s WHEN CAST(bi AS STRING) THEN ('' || -1) ELSE 'a,b' END) AS c0 FROM t MINUS SELECT ('1' || CAST('é' AS INT)) AS c0 FROM u`
- `mismatch` (spark) legacy.timeParserPolicy=CORRECTED, storeAssignmentPolicy=ANSI
  `SELECT a.id, to_char(a.db, '999.99') AS c0, date_sub(trunc(DATE '2000-01-31', 'MM'), 1) AS c1 FROM t a LATERAL VIEW OUTER posexplode(a.ai) e AS p, x`
- `mismatch` (spark) ansi.enabled=false, mapKeyDedupPolicy=LAST_WIN, session.timeZone=Australia/Lord_Howe
  `SELECT id, hour(timestamp_seconds(array_min(ai))) AS c0, to_char(exp(1.5), '999.99') AS c1, if((nvl2(st.a, i, 2) BETWEEN si AND 0), timestamp_millis(si), (ts - INTERVAL 90 MINUTE)) AS c2 FROM u ORDER BY c0, id LIMIT 1`
- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=LEGACY, mapKeyDedupPolicy=EXCEPTION, storeAssignmentPolicy=LEGACY
  `SELECT a.id, b.id AS bid, format_number(a.f, 3) AS c0, b.s AS c1 FROM t a LEFT JOIN u b ON a.k = b.k AND a.b = b.b`
- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=LEGACY, storeAssignmentPolicy=ANSI
  `SELECT a.id, log1p(log10(a.f)) AS c0, locate(a.ast[1], to_char(a.f, '999.99')) AS c1 FROM t a LATERAL VIEW OUTER explode(a.m) e AS mk, x`

## grouping / HAVING binding

- `duck_error` (spark) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, legacy.timeParserPolicy=LEGACY, mapKeyDedupPolicy=LAST_WIN, session.timeZone=+05:30, storeAssignmentPolicy=ANSI
  `SELECT g FROM t GROUP BY g , k HAVING sort_array ( NULL ) IS NULL`
- `mismatch` (spark) legacy.timeParserPolicy=EXCEPTION, session.timeZone=+05:30
  `SELECT b , median ( dl0 ) FROM t GROUP BY b`
- `mismatch` (spark) legacy.timeParserPolicy=CORRECTED
  `SELECT g, k, median((si % f)) AS a0, grouping_id() AS gid FROM t GROUP BY ROLLUP(g, k)`
- `mismatch` (spark) ansi.enabled=false, session.timeZone=America/Los_Angeles
  `SELECT g, var_samp((id div m['b'])) AS a0, bool_or(contains((right(s2, 5) || (vc || g)), s2)) AS a1, median((si % f)) AS a2 FROM t WHERE startswith(substring(ch, 0), vc) GROUP BY g`
- `mismatch` (spark) ansi.enabled=true, function.concatBinaryAsString=true, legacy.timeParserPolicy=LEGACY, mapKeyDedupPolicy=EXCEPTION, session.timeZone=Asia/Kolkata
  `SELECT g, b, median(d) AS a0, count(*) AS gid FROM u GROUP BY CUBE(g, b)`
- `mismatch` (spark) ansi.enabled=true, function.concatBinaryAsString=true, legacy.timeParserPolicy=CORRECTED
  `SELECT b, ti, median(try_divide(coalesce(dl, ti), 100.5BD)) AS a0 FROM t GROUP BY b, ti`
- `mismatch` (spark) ansi.enabled=true, function.eltOutputAsString=true, legacy.timeParserPolicy=CORRECTED, mapKeyDedupPolicy=EXCEPTION, session.timeZone=America/Los_Angeles, storeAssignmentPolicy=STRICT
  `SELECT g, k, median(f) AS a0, grouping(g) AS gid FROM t GROUP BY GROUPING SETS ((g), (k), ())`
- `duck_error` (spark) function.eltOutputAsString=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=EXCEPTION
  `SELECT g, k, percentile((CASE 'a,b' WHEN s2 THEN element_at(ai, 0) ELSE xxhash64(g) END * (7 div si)), 0.5) AS a0, count(*) AS gid FROM u GROUP BY g, k WITH ROLLUP`

## fixed here: map_contains_key with a NULL key (replayed)

- `mismatch` (spark) legacy.sizeOfNull=true, legacy.timeParserPolicy=EXCEPTION
  `SELECT id , map_contains_key ( map_filter ( CASE WHEN b THEN m WHEN b THEN NULL ELSE m END , ( k , v ) -> v IS NULL ) , g ) c0 FROM t ORDER BY c0 , id LIMIT 6`
- `mismatch` (spark) legacy.sizeOfNull=true, legacy.timeParserPolicy=EXCEPTION
  `SELECT CASE WHEN ( NOT map_contains_key ( map ( ) , ch ) ) THEN ( i + - 0 ) WHEN isnotnull ( bi ) THEN NULL END FROM u SORT BY i`
- `mismatch` (spark) function.concatBinaryAsString=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=EXCEPTION
  `SELECT id, factorial(3) AS c0, map_contains_key(map(), CASE (si div bi) WHEN 2147483647 THEN g ELSE vc END) AS c1, array((id & si), id)[5] AS c2, st.b AS c3 FROM u`
- `mismatch` (spark) legacy.timeParserPolicy=CORRECTED, storeAssignmentPolicy=ANSI
  `SELECT a.id, CAST(make_date('2024', 1, 5) AS TIMESTAMP) AS c0, map_contains_key(map_filter(a.m, (k, v) -> v IS NULL), (a.ch || (a.si * a.k))) AS c1 FROM t a SEMI JOIN u b ON a.g = b.g`
- `mismatch` (spark) ansi.enabled=false, decimalOperations.allowPrecisionLoss=true, legacy.sizeOfNull=true, legacy.timeParserPolicy=EXCEPTION, storeAssignmentPolicy=STRICT
  `SELECT g, k, some((map_contains_key(coalesce(map(), m), ch) IS UNKNOWN)) AS a0, count(*) AS gid FROM u GROUP BY GROUPING SETS ((g), (k), ())`
- `mismatch` (spark) ansi.enabled=false, function.concatBinaryAsString=true, legacy.timeParserPolicy=LEGACY, session.timeZone=Australia/Lord_Howe, storeAssignmentPolicy=STRICT
  `WITH c AS (SELECT id, k, g, i AS x, elt(3, CAST(nullif(TIMESTAMP '2024-02-29 12:00:00', ts) AS STRING), CASE WHEN (g LIKE '') THEN substring_index(s2, s, 3) WHEN b THEN CASE WHEN CAST(NULL AS BOOLEAN) THEN s WHEN true THEN st.b WHEN b THEN ch ELSE st.b END END) AS y FROM t) SELECT id, (string(map_co`
- `mismatch` (spark) ansi.enabled=false, function.concatBinaryAsString=true, session.timeZone=Asia/Kolkata
  `SELECT map_contains_key(map(), (s2 || coalesce(k, i))) AS c0 FROM t MINUS SELECT equal_null((bi - id), ti) AS c0 FROM u`
- `mismatch` (spark) ansi.enabled=false, function.concatBinaryAsString=true, session.timeZone=Asia/Kolkata
  `SELECT a.id, b.id AS bid, CASE WHEN map_contains_key(b.m, a.vc) THEN map_contains_key(map_filter(b.m, (k, v) -> v > 0), CASE WHEN a.b THEN a.s ELSE b.st.b END) ELSE (false AND isnotnull(a.k)) END AS c0, map_contains_key(map_filter(a.m, (k, v) -> v IS NULL), CASE xxhash64(a.vc) WHEN abs(a.id) THEN b.`

## other (expressions and functions)

- `duck_error` (spark) decimalOperations.allowPrecisionLoss=true, mapKeyDedupPolicy=LAST_WIN, session.timeZone=-08:00
  `WITH c AS (SELECT id, k, g, CASE WHEN b THEN hash('') WHEN b THEN (NULL div bi) WHEN exists(array(bi, i), x -> x IS NULL) THEN ((ti | id) div CAST(st.a AS SMALLINT)) ELSE (k - (~st.a)) END AS x, CASE WHEN b THEN regexp_extract(lower(NULL), '([a-z]+)', -1) WHEN b THEN NULL WHEN b THEN '1' ELSE (ucase`
- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, mapKeyDedupPolicy=LAST_WIN, session.timeZone=-08:00
  `SELECT CAST ( exp ( a . dl0 ) AS FLOAT ) FROM t a`
- `mismatch` (spark) ansi.enabled=false, function.concatBinaryAsString=true, session.timeZone=Asia/Kolkata
  `SELECT percentile(array_min(array(id, shiftleft(ti, -1))), 0.5) AS a0 FROM t WHERE (vc RLIKE '')`
- `mismatch` (spark) function.concatBinaryAsString=true, legacy.timeParserPolicy=LEGACY, session.timeZone=+05:30
  `SELECT (('1' % ceil(k)) % (CAST(st.a AS FLOAT) % bround(st.a, 5))) AS c0 FROM t EXCEPT ALL SELECT dl0 AS c0 FROM u`
- `mismatch` (spark) storeAssignmentPolicy=ANSI
  `SELECT id, count(1.5) OVER ( ORDER BY s, id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS w0, min(mod(bi, f)) OVER (PARTITION BY g ORDER BY db, id ) AS w1 FROM t WHERE CAST((~st.a) AS BOOLEAN)`
- `duck_error` (spark) legacy.timeParserPolicy=LEGACY
  `SELECT id, try_subtract(1.5, (dl % dl0)) AS c0 FROM t ORDER BY c0 NULLS LAST, id LIMIT 5`
- `mismatch` (spark) decimalOperations.allowPrecisionLoss=true, function.eltOutputAsString=true, legacy.timeParserPolicy=EXCEPTION, mapKeyDedupPolicy=LAST_WIN, session.timeZone=Australia/Lord_Howe, storeAssignmentPolicy=ANSI
  `WITH c AS (SELECT id, k, g, (CASE WHEN b THEN 2147483647 WHEN (i = dl) THEN k WHEN if(true, b, CAST(NULL AS BOOLEAN)) THEN NULL ELSE CAST(ti AS TINYINT) END - nullif(levenshtein(vc, '2024-02-29'), (si & k))) AS x, ('abc' || rpad(s, 0, s2)) AS y FROM t) SELECT id, try_cast(try_subtract(atan2(100.5BD,`
- `mismatch` (spark) storeAssignmentPolicy=STRICT
  `SELECT DISTINCT try_cast((~(~ti)) AS DECIMAL(5,3)) AS c0, power(CAST(dl0 AS DECIMAL(38,0)), CAST('NaN' AS DOUBLE)) AS c1 FROM t`

