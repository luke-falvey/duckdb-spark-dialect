-- A BINARY cast to STRING keeps its bytes in Spark (UTF8String), also when they are not valid UTF-8; functions of the
-- bytes see them as they were (hex, octet_length, bit_length, length, a cast back to BINARY).

SELECT hex(CAST(X'FF' AS STRING)), octet_length(CAST(X'FF' AS STRING)), bit_length(CAST(X'FF' AS STRING)), length(CAST(X'FF' AS STRING)),
       hex(CAST(CAST(X'FF' AS STRING) AS BINARY));

SELECT hex(CAST(b AS STRING)), octet_length(CAST(b AS STRING)), bit_length(CAST(b AS STRING)), length(CAST(b AS STRING)),
       char_length(CAST(b AS STRING)), hex(CAST(CAST(b AS STRING) AS BINARY))
FROM VALUES (X'FF'), (X'C3A9'), (X'E6E6E6'), (X'F09F9880'), (X'80C2'), (X''), (NULL), (X'41FF42') AS t(b);

SELECT var_samp(bit_length(CAST(b AS STRING))) FROM VALUES (X'FF'), (X'FFFF'), (X'C3A9C3') AS t(b);

SELECT hex(string(X'FE41')), length(string(X'F4908080')), hex(CAST(X'414243' AS STRING));
