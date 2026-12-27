-- An id ZoneId.of rejects: no error next to a NULL timestamp. make_timestamp raises over VALUES data, and gives NULL over
-- a table without ANSI (its generated code catches the exception).

-- @setup
CREATE TABLE utz_t(k INT, z STRING, ts TIMESTAMP, d DECIMAL(5, 2), i INT) USING parquet;

-- @setup
INSERT INTO utz_t VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4);

SELECT k, convert_timezone(z, ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, convert_timezone(z, 'UTC', ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, convert_timezone('UTC', z, ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, from_utc_timestamp(ts, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, to_utc_timestamp(ts, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, convert_timezone('bad', ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 0;

SELECT k, convert_timezone('bad', ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;

SELECT k, convert_timezone(d, ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 0;

SELECT k, convert_timezone(d, ts) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;

SELECT k, from_utc_timestamp(ts, 'bad') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 0;

SELECT k, from_utc_timestamp(ts, 'bad') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;

SELECT k, to_utc_timestamp(ts, '+25:00') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 0;

SELECT k, to_utc_timestamp(ts, '+25:00') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) WHERE k = 1;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, 'bad') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, '+25:00') FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, d) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, concat('ba', 'd')) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT k, make_timestamp_ltz(2024, 1, 1, 1, 1, i, z) FROM VALUES (0, 'bad', NULL, -0.01, 1), (1, 'UTC', TIMESTAMP'2024-01-01 00:00:00', 1.5, NULL), (2, NULL, TIMESTAMP'2024-01-01 00:00:00', NULL, 3), (3, 'Asia/Kolkata', TIMESTAMP'2024-01-01 00:00:00', NULL, 4) t(k, z, ts, d, i) ORDER BY k;

SELECT make_timestamp(2024, 1, 1, 1, 1, NULL, 'bad');

SELECT make_timestamp(2024, 13, 1, 1, 1, 1, 'bad');

SELECT make_timestamp(2024, 1, 1, 1, 1, 1, 'bad');

SELECT make_timestamp(2024, 13, 1, 1, 1, 1, 'UTC');

SELECT make_timestamp(2024, 1, 1, 1, 1, 1, NULL);

SELECT from_utc_timestamp(TIMESTAMP'2024-01-01 00:00:00', 'ab c');

SELECT from_utc_timestamp(TIMESTAMP'2024-01-01 00:00:00', '');

SELECT from_utc_timestamp(TIMESTAMP'2024-01-01 00:00:00', 'Factory');

SELECT z, from_utc_timestamp(TIMESTAMP'2024-01-01 00:00:00', z) FROM VALUES ('EST'), ('PST'), ('Z'), ('UT'), ('UTC+5'), ('GMT0'), ('Etc/GMT+3'), ('SystemV/PST8PDT'), ('ROC'), ('+5'), ('Europe/Kyiv') t(z) ORDER BY z;


SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, z) FROM utz_t ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, 'bad') FROM utz_t ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, '+25:00') FROM utz_t ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, d) FROM utz_t ORDER BY k;

SELECT k, make_timestamp(2024, 1, 1, 1, 1, i, concat('ba', 'd')) FROM utz_t ORDER BY k;

SELECT k, make_timestamp_ltz(2024, 1, 1, 1, 1, i, z) FROM utz_t ORDER BY k;

SELECT k FROM utz_t WHERE make_timestamp(2024, 1, 1, 1, 1, k, z) IS NULL ORDER BY k;

SELECT count(make_timestamp(2024, 1, 1, 1, 1, k, z)) FROM utz_t;

SELECT coalesce(string(make_timestamp(2024, 1, 1, 1, 1, k, z)), 'none') c, count(*) FROM utz_t GROUP BY 1 ORDER BY 1;

SELECT a.k, b.k FROM utz_t a JOIN utz_t b ON make_timestamp(2024, 1, 1, 1, 1, a.k, a.z) = make_timestamp(2024, 1, 1, 1, 1, b.k, b.z) ORDER BY 1, 2;
