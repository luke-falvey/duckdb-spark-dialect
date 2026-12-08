-- try_aes_decrypt is TryEval(AesDecrypt(...)) in Spark 3.5: an error in any argument, unbase64 of malformed text
-- included, is NULL too (unbase64 itself raises: Java's MIME decoder skips characters outside the alphabet and rejects
-- a lone final character or a misplaced '=')

SELECT CAST(try_aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '1234567890abcdef', 'ECB', 'PKCS') AS STRING),
       try_aes_decrypt(unbase64('  a  '), '1234567890abcdef', 'ECB', 'PKCS'),
       try_aes_decrypt(unhex('00'), CAST(unbase64('a') AS STRING)),
       try_aes_decrypt(unhex('00'), '1234567890abcdef', 'GCM', 'DEFAULT', CAST(unbase64('YQ=a') AS STRING)),
       try_aes_decrypt(unbase64('3lmwu+Mw0H3fi5NDvcu9lg=='), '0000000000000000', 'ECB');

SELECT s, try_aes_decrypt(unbase64(s), '1234567890abcdef', 'ECB', 'PKCS') IS NULL
FROM VALUES ('3lmwu+Mw0H3fi5NDvcu9lg=='), ('a'), ('YQ='), ('===='), (NULL) AS t(s);

SELECT hex(unbase64(s)) FROM VALUES ('ab'), ('abc'), ('YW Jj'), ('YWJj!'), ('Y*W*J*j'), ('YQ=='), ('YQ'), ('é'), (''), ('+/+/'), ('YWJjZA') AS t(s);

SELECT unbase64('a');

SELECT unbase64('YQ=a');
