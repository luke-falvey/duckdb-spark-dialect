-- window(), session_window() and window_time(): where they may stand, their argument checks, the rows they drop and the
-- names of their columns; an INSERT whose query is an empty SELECT.

-- @setup
CREATE TABLE twin_q(id INT, t TIMESTAMP, s STRING, d DATE) USING parquet;

-- @setup
INSERT INTO twin_q VALUES (1,TIMESTAMP'2024-01-01 00:03:00','2024-01-01 00:03:00',DATE'2024-01-01'),(2,TIMESTAMP'2024-01-01 00:07:00','x',NULL),(3,NULL,NULL,DATE'1969-12-31');

-- @setup
CREATE TABLE twin_n(id INT, n TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO twin_n VALUES (1,TIMESTAMP_NTZ'2024-01-01 10:20:00'),(2,TIMESTAMP_NTZ'2024-01-01 10:22:00'),(3,NULL);

-- @setup
CREATE VIEW twin_v AS SELECT window(t, '1 hour') window, id FROM twin_q;

-- @setup
CREATE TABLE twin_ip(a INT, p INT) USING parquet PARTITIONED BY (p);

SELECT window_time(window), count(*) FROM twin_v GROUP BY window;

SELECT window_time(window) FROM twin_v GROUP BY window;

SELECT max(window_time(window)) FROM twin_v;

SELECT max(window_time(window)) FROM twin_v GROUP BY window;

SELECT window_time(window), count(*) FROM twin_v GROUP BY window_time(window);

SELECT window_time(window), count(*) FROM twin_v GROUP BY window, window_time(window);

SELECT window_time(window), count(*) FROM twin_v GROUP BY 1;

SELECT count(*) FROM twin_v GROUP BY window_time(window);

SELECT window, count(*) FROM twin_v GROUP BY window HAVING window_time(window) IS NOT NULL;

SELECT count(*) c FROM twin_v GROUP BY window ORDER BY window_time(window);

SELECT window_time(window(t, '1 hour')), count(*) FROM twin_q GROUP BY window(t, '1 hour');

SELECT window_time(window), count(*) FROM twin_q GROUP BY window(t, '1 hour');

SELECT id, window_time(window) FROM twin_v WHERE window_time(window) IS NOT NULL ORDER BY window_time(window), id;

SELECT window_time(window), window_time(window) FROM twin_v;

SELECT count(window_time(window)) OVER () FROM twin_v;

SELECT a.id FROM twin_v a JOIN twin_v b ON window_time(a.window) = window_time(b.window) AND a.id < b.id;

SELECT window(window_time(window), '2 hours').start, count(*) FROM twin_v GROUP BY window(window_time(window), '2 hours');

SELECT window(window, '2 hours').start, count(*) FROM (SELECT window FROM twin_q GROUP BY window(t, '1 hour')) GROUP BY window(window, '2 hours');

SELECT window_time(NULL);

SELECT window_time(1);

SELECT window_time(named_struct('start', TIMESTAMP'2024-01-01', 'end', TIMESTAMP'2024-01-02'));

SELECT window(t, '1 hour'), window(t, '2 hours') FROM twin_q;

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour'), window(t, '2 hours');

SELECT id, window(t, '1 hour').start FROM twin_q ORDER BY id;

SELECT window(t, '1 hour', '10 minutes').start FROM twin_q WHERE id = 1 ORDER BY 1;

SELECT id FROM twin_q WHERE window(t, '1 hour').start IS NOT NULL;

SELECT id FROM twin_q ORDER BY window(t, '1 hour').start, id;

SELECT window(t, '1 hour', '1 hour', '15 minutes').start FROM twin_q ORDER BY id;

SELECT window(t, '0 hour') FROM twin_q;

SELECT window(t, '1 month') FROM twin_q;

SELECT window(t, '-1 hour') FROM twin_q;

SELECT window(t, '1 hour', '2 hours') FROM twin_q;

SELECT window(t, 'x') FROM twin_q;

SELECT window(id, '1 hour') FROM twin_q;

SELECT window(t, INTERVAL 1 HOUR) FROM twin_q;

SELECT session_window(t, '5 minutes') FROM twin_q;

SELECT session_window(t, CASE WHEN id = 1 THEN '1 minute' ELSE '10 minutes' END).start s, count(*) FROM twin_q GROUP BY session_window(t, CASE WHEN id = 1 THEN '1 minute' ELSE '10 minutes' END) ORDER BY 1;

CREATE VIEW twin_v0 AS SELECT window(t, '1 hour'), id FROM twin_q;

CREATE VIEW twin_v1 AS SELECT window(t, '1 hour') AS window, id FROM twin_q;

CREATE VIEW twin_v2 AS SELECT window(t, '1 hour') AS w, id FROM twin_q;

SELECT id, window(t, '1 hour', '30 minutes').start FROM twin_q ORDER BY id, 2;

SELECT id, window(s, '1 hour').start FROM twin_q ORDER BY id;

SELECT id, window(d, '1 hour').start FROM twin_q ORDER BY id;

SELECT id, window(NULL, '1 hour').start FROM twin_q ORDER BY id;

SELECT id, window(true, '1 hour').start FROM twin_q ORDER BY id;

SELECT id, window(1.5, '1 hour').start FROM twin_q ORDER BY id;

SELECT count(*) FROM twin_q GROUP BY window(id, '1 hour');

SELECT count(*), window.start FROM twin_q GROUP BY window(s, '1 hour');

SELECT count(*) FROM twin_q GROUP BY window(t, '0 hour');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 month');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '2 hours');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '-1 hours');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '1 hour', '2 hours');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '1 hour', '-2 hours');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '1 hour', '1 hours');

SELECT count(*), window.start FROM twin_q GROUP BY window(t, '1 hour', '1 hour', '-15 minutes');

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '1 month');

SELECT count(*) FROM twin_q GROUP BY window(t, '');

SELECT count(*) FROM twin_q GROUP BY window(t);

SELECT count(*) FROM twin_q GROUP BY window(t, '1 hour', '1 hour', '1 minute', '1');

SELECT id, session_window(t, '5 minutes').start s, session_window(t, '5 minutes').end e FROM twin_q ORDER BY id;

SELECT id, session_window.start FROM (SELECT id, session_window(t, '5 minutes') FROM twin_q) ORDER BY id;

SELECT id, session_window(t, '0 minutes').start s FROM twin_q ORDER BY id;

SELECT id, session_window(t, '-1 minutes').start s FROM twin_q ORDER BY id;

SELECT id, session_window(t, '1 month').end s FROM twin_q ORDER BY id;

SELECT id, session_window(t, INTERVAL 5 MINUTES).end s FROM twin_q ORDER BY id;

SELECT id, session_window(id, '1 minute').end s FROM twin_q ORDER BY id;

SELECT id, session_window(t, 5).end s FROM twin_q ORDER BY id;

SELECT id, session_window(t, 'x').end s FROM twin_q ORDER BY id;

SELECT count(*) FROM twin_q GROUP BY session_window(t, 'x');

SELECT count(*) FROM twin_q GROUP BY session_window(t, '-5 minutes');

SELECT count(*) FROM twin_q GROUP BY session_window(t, '1 month');

SELECT count(*) FROM twin_q GROUP BY session_window(t, 5);

SELECT count(*) FROM twin_q GROUP BY session_window(id, '1 minute');

SELECT count(*) FROM twin_q GROUP BY session_window(t);

SELECT session_window(t, '5 minutes'), window(t, '1 hour') FROM twin_q;

SELECT count(*) FROM twin_q GROUP BY session_window(t, '5 minutes'), window(t, '1 hour');

SELECT window(w, '2 hours').start, count(*) FROM (SELECT window(t, '1 hour') w, id FROM twin_q) GROUP BY window(w, '2 hours');

SELECT window_time(w), count(*) FROM (SELECT window(t, '1 hour') w, id FROM twin_q) GROUP BY w;

SELECT window(w, '2 hours').start, id FROM (SELECT window(t, '1 hour') w, id FROM twin_q) ORDER BY id;

SELECT window(t, '1 hour').start FROM twin_q WHERE id = 3;

SELECT id FROM twin_q WHERE window(t, '1 hour').start IS NULL;

SELECT DISTINCT window(t, '1 hour').start FROM twin_q;

SELECT max(window(t, '1 hour').start) FROM twin_q;

SELECT window(t, 3600000000L).end FROM twin_q WHERE id = 1;

SELECT window(t, 3600000000).end FROM twin_q WHERE id = 1;

SELECT window(t, '1 hour 30 minutes').end FROM twin_q WHERE id = 1;

SELECT window(t, 'interval 90 minutes').end FROM twin_q WHERE id = 1;

SELECT window(t, concat('1', ' hour')).end FROM twin_q WHERE id = 1;

SELECT id, window FROM (SELECT id, window(t, '1 hour') FROM twin_q) ORDER BY id;

SELECT *, window(t, '1 hour').start FROM twin_q ORDER BY id;

SELECT twin_q.*, window(t, '1 hour', '30 minutes').start FROM twin_q ORDER BY id, 5;

SELECT *, session_window(t, '1 hour').start x FROM twin_q ORDER BY id;

SELECT a.id, b.id, window(a.t, '1 hour').start FROM twin_q a JOIN twin_q b ON a.id = b.id ORDER BY 1;

SELECT a.id, b.id, window(a.t, '1 hour').start FROM twin_q a JOIN twin_q b USING (id) ORDER BY 1;

SELECT id, row_number() OVER (ORDER BY id) r, window(t, '1 hour').start FROM twin_q ORDER BY id;

SELECT id, window(t, '1 hour').start s FROM twin_q UNION ALL SELECT id, window(t, '2 hours').start FROM twin_q ORDER BY 1, 2;

SELECT window('2024-01-01 10:20:00', '15 minutes').start;

SELECT window(TIMESTAMP_NTZ'2024-01-01 10:20:00', '15 minutes').start;

SELECT id, date_format(window(t, '1 hour').end, 'HH') h FROM twin_q WHERE window(t, '1 hour').end > '2024-01-01' ORDER BY id;

INSERT INTO twin_ip PARTITION( p = 1 ) BY NAME SELECT;

INSERT INTO twin_ip SELECT;

INSERT INTO twin_ip BY NAME SELECT;

INSERT INTO twin_ip PARTITION(p=1) SELECT;

SELECT typeof(window(n, '15 minutes')) FROM twin_n;

SELECT typeof(window(n, '15 minutes', '5 minutes')) FROM twin_n;

SELECT typeof(session_window(n, '15 minutes')) FROM twin_n;

SELECT typeof(window_time(window)) FROM (SELECT window(n, '15 minutes') FROM twin_n);

SELECT typeof(first(window)), count(*) FROM twin_n GROUP BY window(n, '15 minutes');

SELECT typeof(first(session_window)), count(*) FROM twin_n GROUP BY session_window(n, '15 minutes');

SELECT session_window.start, session_window.end, count(*) FROM twin_n GROUP BY session_window(n, '15 minutes');

SELECT typeof(window.start), count(*) FROM twin_n GROUP BY window(n, '15 minutes', '5 minutes') ORDER BY window.start;

SELECT typeof(window(DATE'2024-01-01', '1 hour'));

SELECT typeof(window('2024-01-01', '1 hour'));

SELECT typeof(window(NULL, '1 hour'));

SELECT typeof(window(w, '2 hours')) FROM (SELECT window(n, '1 hour') w FROM twin_n);

SELECT CAST(window(n, '1 hour').start AS STRING) FROM twin_n ORDER BY id;

SELECT CAST(window(n, '1 hour', '30 minutes').start AS STRING) x FROM twin_n ORDER BY id, x;

SELECT CAST(window(CAST(n AS TIMESTAMP), '1 hour').start AS STRING) FROM twin_n ORDER BY id;

SELECT CAST(session_window(n, '1 hour').end AS STRING) FROM twin_n ORDER BY id;

SELECT CAST(window_time(window(n, '1 hour')) AS STRING) FROM twin_n ORDER BY id;

SELECT CAST(window(window(n, '1 hour'),'2 hours').start AS STRING) FROM twin_n;
