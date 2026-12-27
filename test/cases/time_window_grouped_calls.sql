-- The grouping window(...) call again inside an expression of the select list; the names of datetime + interval sums.

-- @setup
CREATE TABLE win_g(id INT, ts TIMESTAMP) USING parquet;

-- @setup
INSERT INTO win_g VALUES (1, TIMESTAMP'2024-01-01 00:15:00'), (2, TIMESTAMP'2024-01-02 00:15:00');

-- @setup
CREATE TABLE sum_q(id INT, ts TIMESTAMP, n TIMESTAMP_NTZ, d DATE, i INTERVAL DAY TO SECOND, s STRING) USING parquet;

SELECT window(ts, '1 day').start, count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT string(window(ts, '1 day').start), count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT string(window(ts, '1 day')), count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT string(window.start), count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT window(ts, '1 day').start, count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY window(ts, '1 day').start;

SELECT string(window(ts, '1 day').start) s, count(*) FROM win_g GROUP BY window(ts, '1 day') HAVING window(ts, '1 day').end > TIMESTAMP'2024-01-02' ORDER BY s;

SELECT hour(window(ts, '1 day').start), id FROM win_g ORDER BY id;

SELECT date_format(window(ts, '1 day').start, 'dd'), sum(id) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT date_format(session_window(ts, '1 day').start, 'dd'), sum(id) FROM win_g GROUP BY session_window(ts, '1 day') ORDER BY 1;

SELECT string(window(ts, '1 day').start), id FROM win_g GROUP BY window(ts, '1 day').start, id ORDER BY 1;

SELECT date(window(ts, '1 day').start), count(*) FROM win_g GROUP BY date(window(ts, '1 day').start) ORDER BY 1;

SELECT count(*) c FROM win_g GROUP BY window(ts, '1 day') ORDER BY string(window(ts, '1 day').start) DESC;

SELECT count(*) c FROM win_g GROUP BY window(ts, '1 day') HAVING hour(window(ts, '1 day').start) = 0 ORDER BY c;

SELECT string(window(ts, '1 day', '12 hours').start), count(*) FROM win_g GROUP BY window(ts, '1 day', '12 hours') ORDER BY 1;

SELECT string(window(ts, '1 day').start), (SELECT max(string(window(ts, '1 day').start)) FROM win_g), count(*) FROM win_g GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT string(session_window(ts, '1 hour').end), count(*) FROM win_g GROUP BY session_window(ts, '1 hour') HAVING count(*) > 0 ORDER BY 1;

SELECT string(window(ts, '1 day').start), count(*) FROM win_g WHERE window(ts, '1 day').start > TIMESTAMP'2024-01-01 10:00:00' GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT max(string(window(ts, '1 day').start)) FROM win_g;

SELECT max(window(ts, '1 day').start), min(id) FROM win_g GROUP BY id ORDER BY 2;

SELECT string(window(ts, '1 day').start), count(*) FROM win_g GROUP BY 1 ORDER BY 1;

SELECT string(window(ts, '1 day').start), count(*) FROM win_g GROUP BY ALL ORDER BY 1;

SELECT window(ts, '1 day') w, count(*) FROM win_g GROUP BY w ORDER BY w;

SELECT string(window(ts, '1 day').start), count(*) FROM win_g GROUP BY ROLLUP(window(ts, '1 day')) ORDER BY 1;

SELECT string(window(ts, '1 day').start), id, count(*) FROM win_g GROUP BY GROUPING SETS ((window(ts, '1 day'), id), (id)) ORDER BY 1, 2;

SELECT i + ts, string(i + ts), string(ts + i), i + d, string(i + d), i + n, day(i + ts), i + s, string(i + s), i + i, string(i + i) FROM sum_q;

SELECT (i + ts) + i, i + (i + ts), concat(i + ts, 'x'), -i + ts, string(-i + ts), string(ts - i) FROM sum_q;
