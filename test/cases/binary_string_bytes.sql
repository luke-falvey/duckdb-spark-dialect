-- A BINARY cast to STRING keeps its bytes in Spark (UTF8String), also when they are not valid UTF-8; functions of the
-- bytes see them as they were (hex, octet_length, bit_length, length, a cast back to BINARY).

SELECT hex(CAST(X'FF' AS STRING)), octet_length(CAST(X'FF' AS STRING)), bit_length(CAST(X'FF' AS STRING)), length(CAST(X'FF' AS STRING)),
       hex(CAST(CAST(X'FF' AS STRING) AS BINARY));

SELECT hex(CAST(b AS STRING)), octet_length(CAST(b AS STRING)), bit_length(CAST(b AS STRING)), length(CAST(b AS STRING)),
       char_length(CAST(b AS STRING)), hex(CAST(CAST(b AS STRING) AS BINARY))
FROM VALUES (X'FF'), (X'C3A9'), (X'E6E6E6'), (X'F09F9880'), (X'80C2'), (X''), (NULL), (X'41FF42') AS t(b);

SELECT var_samp(bit_length(CAST(b AS STRING))) FROM VALUES (X'FF'), (X'FFFF'), (X'C3A9C3') AS t(b);

SELECT hex(string(X'FE41')), length(string(X'F4908080')), hex(CAST(X'414243' AS STRING));

-- hashes and encodings of the cast read the bytes too
SELECT md5(CAST(b AS STRING)), sha1(CAST(b AS STRING)), sha2(CAST(b AS STRING), 256), sha2(CAST(b AS STRING), 512), crc32(CAST(b AS STRING)),
       base64(CAST(b AS STRING)), xxhash64(CAST(b AS STRING)), hash(CAST(b AS STRING))
FROM VALUES (X'FF'), (X'80'), (X'C3A9'), (X'41FF42'), (NULL) AS t(b);

SELECT md5(CAST(X'FF' AS STRING)), xxhash64(CAST(X'80' AS STRING), 1), hash(CAST(X'FE' AS STRING), CAST(X'FF' AS STRING));

-- a branch of CASE, IF or COALESCE that is the cast keeps the bytes; the other branches are strings read as their bytes
SELECT b, md5(CASE WHEN k = 1 THEN (0 || k) ELSE try_cast(b AS STRING) END), hex(IF(k = 2, CAST(b AS STRING), 'x')),
       length(coalesce(CAST(b AS STRING), 'é')), sha1(CASE k WHEN 1 THEN NULL WHEN 2 THEN string(b) ELSE CAST(b AS STRING) END),
       hex(CAST(nvl(CAST(b AS STRING), 'z') AS BINARY)), hash(CASE WHEN k > 0 THEN CAST(b AS STRING) END)
FROM VALUES (X'FF', 0), (X'80', 3), (X'00FF', 2), (X'FFFF', 1), (NULL, 2), (X'C3A9', 0) AS t(b, k);

-- nullif, and branches nested twenty deep
SELECT hex(nullif(CAST(b AS STRING), 'q')),
       hex(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(nvl(CAST(b AS STRING), NULL), NULL), NULL), NULL),
           NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), NULL), 'n'))
FROM VALUES (X'FF'), (X'80'), (NULL) AS t(b);
