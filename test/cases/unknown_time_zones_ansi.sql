-- make_timestamp under ANSI: an unknown zone fails, unless another argument is NULL.
-- @set spark.sql.ansi.enabled=true

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 0;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, 'bad') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;
